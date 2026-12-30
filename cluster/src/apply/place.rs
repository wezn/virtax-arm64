use super::{Answer, Applied, Refusal, given, member_name, model, proto, worker_at};
use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use super::Phase;
use crate::state::places::LayerKey as PlaceKey;
use crate::state::places::LayerKey as PinKey;
use crate::state::{
    LayerKey, Layers, MachineMoving, MachineOn, Machines, MemberTakingMachines, Members, Pool,
    Pools, Regions, State, Taken,
};

#[derive(Debug, Clone, Default)]
pub struct Need {
    pub cpus: u32,
    pub memory: u64,
    pub reach: Reach,
    /// From the eighth rules: what the machine needs of its worker. None
    /// below them, where no worker is told apart by it.
    pub needs: Option<model::Needs>,
    /// From the thirteenth rules: where the memory under the machine is
    /// found, which a worker that puts no memory away keeps beside it.
    pub under: Under,
    /// What a pass that places many machines reckons once for all of its
    /// picks; none for a placement alone.
    pub memo: Option<Rc<Memo>>,
}

/// What a pass that places many machines reckons once for every pick it
/// makes, as each pick would reckon it: of each worker, the layers under
/// the machines counted on it and their size, and the layers pinned. Right
/// for as long as the pass changes nothing a pick reads: a pass that places
/// a machine, or takes one off its way, says so ([`Memo::placed`]), and the
/// workers' layers are reckoned again at the next pick. What is pinned
/// changes by no placement.
#[derive(Debug, Default)]
pub struct Memo {
    under: RefCell<BTreeMap<String, (BTreeSet<String>, u64)>>,
    pinned: OnceCell<BTreeSet<PinKey>>,
    layers: RefCell<Option<(Under, BTreeSet<String>)>>,
}

impl Memo {
    /// The pass placed a machine or took one off its way: what is under
    /// the workers' machines is reckoned again.
    pub fn placed(&self) {
        self.under.borrow_mut().clear();
        self.layers.borrow_mut().take();
    }

    /// The layers under the machine being picked for, reckoned once for
    /// all the workers it is weighed against.
    pub fn layers_of(&self, state: &State, under: &Under) -> BTreeSet<String> {
        let mut layers = self.layers.borrow_mut();
        match layers.as_ref() {
            Some((of, found)) if of == under => found.clone(),
            _ => {
                let found = under_of(state, under);
                *layers = Some((under.clone(), found.clone()));
                found
            }
        }
    }

    /// The layers under the machines counted on `worker`, and their size.
    fn under<R>(
        &self,
        state: &State,
        worker: &str,
        then: impl FnOnce(&BTreeSet<String>, u64) -> R,
    ) -> R {
        let mut under = self.under.borrow_mut();
        let (layers, size) = under.entry(String::from(worker)).or_insert_with(|| {
            let layers = under_worker(state, worker);
            let size = size_of(state, worker, &layers);
            (layers, size)
        });
        then(layers, *size)
    }

    fn pinned(&self, state: &State) -> &BTreeSet<PinKey> {
        self.pinned.get_or_init(|| super::pin::pinned_all(state))
    }
}

/// Where the memory under a machine being placed is found: the layers a
/// worker that puts no memory away keeps whole beside the pages the machine
/// writes, counted from the thirteenth rules ([`Reckoned`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Under {
    /// Nothing is under it: it starts from no memory.
    #[default]
    Nothing,
    /// It is made from this point: the point's memory is under it.
    Point(String),
    /// It is this machine, as the state has it ([`under_machine`]).
    Machine(String),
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
            under: Under::Nothing,
            memo: None,
        })
    }

    /// The need of `machine` as the state has it: its shape, from the eighth
    /// rules what it needs of a worker, and the memory under it.
    pub fn of_machine(state: &State, machine: &proto::Placed) -> Self {
        Self {
            needs: crate::rules::eighth(state).then(|| super::architecture::needs_of(machine)),
            under: Under::Machine(machine.id.clone()),
            ..Self::of(machine.shape.as_ref())
        }
    }

    fn anywhere(&self) -> Self {
        Self {
            reach: Reach::Anywhere,
            ..self.clone()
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
fn fabric_why(state: &State, workers: &[&proto::Member], need: &Need, of: Of) -> &'static str {
    let session = workers.iter().any(|member| {
        room(state, member, &need.anywhere()).is_some() && super::fabric::session_up(member)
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
fn no_session(state: &State, workers: &[&proto::Member], need: &Need, of: Of) -> Refusal {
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
pub fn only_the_fabric_why(state: &State, named: &str, need: &Need) -> Option<&'static str> {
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
            .any(|member| room(state, member, &need.anywhere()).is_some());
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

/// Whether a worker puts memory away: it says the room it has to, as only
/// such a worker does, from its first report on and at every report after.
/// Read from its last report: a worker of a build before the thirteenth's
/// says none at a report whose reading of its module failed, and is counted
/// for that report as putting nothing away, the stricter side; a cluster is
/// raised to the thirteenth only once every worker's build is of it, which
/// says what it last read instead.
fn puts_away(member: &proto::Member) -> bool {
    member.put_away_room.is_some()
}

/// From the fourteenth rules, of a worker that puts memory away, what it
/// lets its machines hold and its put-away file, as it last said them: its
/// keep, and what it has put away with the room it has for more. Such a
/// worker is not asked to have a machine's whole memory free: everything
/// given to its machines, with the machine to be placed, must fit in its
/// keep and that file together; the rest of the host is its own. None
/// below the fourteenth rules, for a worker that puts nothing away, and for
/// one that has not said its keep, each asked as before.
fn put_away_file(state: &State, member: &proto::Member) -> Option<(u64, u64)> {
    let kept = member.memory_kept?;
    (crate::rules::fourteenth(state) && puts_away(member)).then(|| {
        (
            kept,
            member
                .memory_put_away
                .unwrap_or(0)
                .saturating_add(member.put_away_room.unwrap_or(0)),
        )
    })
}

/// The layers of memory under `machine`, as `state` has it: those of each
/// of its regions but the region's own, its top; with no region, every
/// layer of the point it is carried on from.
pub fn under_machine(state: &State, machine: &proto::Placed) -> BTreeSet<String> {
    let mut regions = state.table::<Regions>().of_machine(&machine.id).peekable();
    if regions.peek().is_some() {
        return regions
            .flat_map(|region| {
                region
                    .layers
                    .split_last()
                    .map_or(&[][..], |(_, under)| under)
            })
            .cloned()
            .collect();
    }
    machine
        .from
        .as_deref()
        .map(|point| under_point(state, point))
        .unwrap_or_default()
}

/// Every layer of the memory taken of `point`: from the fifteenth rules, of
/// the hidden point it carries when it was captured of a hibernated machine.
fn under_point(state: &State, point: &str) -> BTreeSet<String> {
    let point = match crate::rules::fifteenth(state) {
        true => super::carrier(state, point),
        false => String::from(point),
    };
    state
        .table::<Taken>()
        .get(&point)
        .and_then(|taken| taken.taken.as_ref())
        .into_iter()
        .flat_map(|taken| &taken.memory)
        .flat_map(|region| region.layers.iter().cloned())
        .collect()
}

fn under_of(state: &State, under: &Under) -> BTreeSet<String> {
    match under {
        Under::Nothing => BTreeSet::new(),
        Under::Point(point) => under_point(state, point),
        Under::Machine(id) => state
            .table::<Machines>()
            .get(id)
            .map(|machine| under_machine(state, machine))
            .unwrap_or_default(),
    }
}

/// Every layer under the machines counted on `worker`, as [`given_to`]
/// counts them: on it and wanted running or paused, or moving to it.
fn under_worker(state: &State, worker: &str) -> BTreeSet<String> {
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
        .flat_map(|machine| under_machine(state, machine))
        .collect()
}

/// The bytes of `layers` of memory, each by the places the pool holds for
/// it, as a worker counts what it keeps of them. A layer the pool holds no
/// place for counts nothing: one of a point not ready yet, whose machine
/// goes on the worker that has the point, where its pages are already;
/// placement then places it as before the thirteenth rules, and that
/// worker's own reckoning of what its host can hold is the guard.
fn size_of<'a>(state: &State, worker: &str, layers: impl IntoIterator<Item = &'a String>) -> u64 {
    let mut layers = layers.into_iter().peekable();
    if layers.peek().is_none() {
        return 0;
    }
    let segment = match state.table::<Pools>().get(&String::from(worker)) {
        Some(pool) => super::segment_of(state, pool.pool()),
        None => super::segment_of(state, &proto::WorkerPool::default()),
    };
    let places = state.segments();
    layers
        .map(|layer| {
            places
                .count_on_key(&PlaceKey::Memory(layer.clone()))
                .saturating_mul(segment)
        })
        .fold(0, u64::saturating_add)
}

/// What a machine adds to a worker and what the worker was given, as
/// placement counts them: the machine's own memory, and from the thirteenth
/// rules, on a worker that puts no memory away, every layer under it the
/// worker is not counted for yet, each layer counted once however many
/// machines there have it under them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reckoned {
    /// What the worker was given, the layers under its machines with it.
    pub given: u64,
    /// Of `given`, the layers under its machines.
    pub under_given: u64,
    /// What the machine adds to that.
    pub more_given: u64,
    /// What it needs of the memory free there: a layer the worker already
    /// has here is in the memory it uses.
    pub more_free: u64,
    /// Of `more_free` and `more_given`, what the point under it needs.
    pub point_free: u64,
    pub point_given: u64,
}

/// [`Reckoned`] of a machine adding `more` bytes of its own, with `under`
/// under it, to `worker`: none for a node that is no worker.
pub fn reckon(state: &State, worker: &str, more: u64, under: &Under) -> Option<Reckoned> {
    let member = worker_at(state, worker).ok()?;
    Some(reckoned(state, worker, member, more, under, None))
}

fn reckoned(
    state: &State,
    worker: &str,
    member: &proto::Member,
    more: u64,
    under: &Under,
    memo: Option<&Memo>,
) -> Reckoned {
    let given = given_to(state, worker);
    let plain = Reckoned {
        given,
        under_given: 0,
        more_given: more,
        more_free: more,
        point_free: 0,
        point_given: 0,
    };
    if !crate::rules::thirteenth(state) || puts_away(member) {
        return plain;
    }
    let new = match memo {
        Some(memo) => memo.layers_of(state, under),
        None => under_of(state, under),
    };
    let reckon_with = |counted: &BTreeSet<String>, under_given: u64| {
        let added: Vec<&String> = new.difference(counted).collect();
        let here = |layer: &&String| {
            state
                .table::<Layers>()
                .get(&LayerKey::Memory((*layer).clone()))
                .is_some_and(|stored| stored.here.iter().any(|node| node == worker))
        };
        let point_given = size_of(state, worker, added.iter().copied());
        let point_free = size_of(
            state,
            worker,
            added.iter().copied().filter(|layer| !here(layer)),
        );
        (under_given, point_given, point_free)
    };
    let (under_given, point_given, point_free) = match memo {
        Some(memo) => memo.under(state, worker, reckon_with),
        None => {
            let counted = under_worker(state, worker);
            let under_given = size_of(state, worker, &counted);
            reckon_with(&counted, under_given)
        }
    };
    Reckoned {
        given: given.saturating_add(under_given),
        under_given,
        more_given: more.saturating_add(point_given),
        more_free: more.saturating_add(point_free),
        point_free,
        point_given,
    }
}

fn takes(
    state: &State,
    worker: &str,
    member: &proto::Member,
    cpus: u32,
    more: u64,
    under: &Under,
    memo: Option<&Memo>,
) -> bool {
    if member.cpus.is_some_and(|most| cpus > most) {
        return false;
    }
    let Some(total) = member.memory_total else {
        return true;
    };
    let reckoned = reckoned(state, worker, member, more, under, memo);
    let in_use = member.memory_in_use.unwrap_or(0);
    let given = reckoned.given.saturating_add(reckoned.more_given);
    let free = match put_away_file(state, member) {
        Some((kept, file)) => given <= kept.saturating_add(file),
        None => total
            .checked_sub(in_use)
            .is_some_and(|free| free >= reckoned.more_free),
    };
    #[expect(
        clippy::cast_precision_loss,
        reason = "bytes of memory are far below 2^53"
    )]
    let under = ratio(member).is_none_or(|times| given as f64 <= total as f64 * times);
    free && under
}

/// What a worker is short of for a machine of `cpus` processors that adds
/// `more` bytes to what it was given, as [`takes`] judges it, the first that
/// holds: its processors, the memory free on it, or the memory it may still
/// give under its overcommit. None when [`takes`] would take it. For the
/// words a caller is told beside the record's answer; placement itself asks
/// [`takes`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Short {
    Processors {
        has: u32,
        needs: u32,
    },
    Memory {
        free: u64,
        total: u64,
        needs: u64,
        /// From the thirteenth rules, of `needs`, what the point the machine
        /// starts from needs more there.
        point: u64,
    },
    /// From the fourteenth rules, of a worker that puts memory away: what
    /// it has given and the machine needs passes what it lets its machines
    /// hold and its put-away file together.
    PutAway {
        given: u64,
        kept: u64,
        file: u64,
        needs: u64,
    },
    MayGive {
        given: u64,
        total: u64,
        times: f64,
        needs: u64,
        /// From the thirteenth rules, of `needs`, what the point the machine
        /// starts from needs more there.
        point: u64,
        /// From the thirteenth rules, of `given`, the memory under the
        /// worker's machines, of the points they start from.
        under: u64,
    },
}

pub fn short_of(
    state: &State,
    worker: &str,
    member: &proto::Member,
    cpus: u32,
    more: u64,
    under: &Under,
) -> Option<Short> {
    if let Some(most) = member.cpus.filter(|most| cpus > *most) {
        return Some(Short::Processors {
            has: most,
            needs: cpus,
        });
    }
    let total = member.memory_total?;
    let reckoned = reckoned(state, worker, member, more, under, None);
    let in_use = member.memory_in_use.unwrap_or(0);
    if let Some((kept, file)) = put_away_file(state, member) {
        if reckoned.given.saturating_add(reckoned.more_given) > kept.saturating_add(file) {
            return Some(Short::PutAway {
                given: reckoned.given,
                kept,
                file,
                needs: reckoned.more_given,
            });
        }
    } else if !total
        .checked_sub(in_use)
        .is_some_and(|free| free >= reckoned.more_free)
    {
        return Some(Short::Memory {
            free: total.saturating_sub(in_use),
            total,
            needs: reckoned.more_free,
            point: reckoned.point_free,
        });
    }
    let given = reckoned.given;
    let times = ratio(member)?;
    #[expect(
        clippy::cast_precision_loss,
        reason = "bytes of memory are far below 2^53"
    )]
    let under = given.saturating_add(reckoned.more_given) as f64 <= total as f64 * times;
    (!under).then_some(Short::MayGive {
        given,
        total,
        times,
        needs: reckoned.more_given,
        point: reckoned.point_given,
        under: reckoned.under_given,
    })
}

/// How many workers the record's words ([`short_of_whom`]) name, before they
/// say how many more there are: the words stay short however many workers a
/// cluster has.
pub const SHORTS_NAMED: usize = 3;

/// What each worker a machine of `cpus` processors adding `more` bytes could
/// have gone to is short of (the one `named`, or every worker taking
/// machines but `not`), by [`short_of`], by name: the one reckoning a
/// refusal's words and the record's are both made from. None when there is
/// no such worker, or one of them is short of nothing weighed here
/// (something else keeps the machine off).
fn shorts<'a>(
    state: &'a State,
    named: Option<&str>,
    not: Option<&str>,
    cpus: u32,
    more: u64,
    under: &Under,
) -> Option<Vec<(&'a str, Short)>> {
    let members = state.table::<Members>();
    let mut workers: Vec<(&str, &proto::Member)> = match named {
        Some(named) => members
            .in_order()
            .filter_map(|member| Some((member_name(member)?, member)))
            .filter(|(name, _)| *name == named)
            .collect(),
        None => members
            .on::<MemberTakingMachines>(&true)
            .filter_map(|member| Some((member_name(member)?, member)))
            .filter(|(name, _)| Some(*name) != not)
            .collect(),
    };
    workers.sort_by_key(|(name, _)| *name);
    workers.dedup_by(|(one, _), (other, _)| one == other);
    if workers.is_empty() {
        return None;
    }
    workers
        .into_iter()
        .map(|(name, member)| Some((name, short_of(state, name, member, cpus, more, under)?)))
        .collect()
}

/// Why a machine has no room, as a refusal says it: what each worker it
/// could have gone to is short of, with its figures, reckoned when it is
/// asked. Every worker is named; these words are no agreed state.
pub fn why_short(
    state: &State,
    named: Option<&str>,
    not: Option<&str>,
    cpus: u32,
    more: u64,
    under: &Under,
) -> Option<String> {
    let shorts = shorts(state, named, not, cpus, more, under)?;
    let kind = |short: &Short| match short {
        Short::Processors { .. } => "processors",
        Short::Memory { .. } => "free memory",
        Short::PutAway { .. } => "memory with its put-away file",
        Short::MayGive { .. } => "memory it may still give",
    };
    let mut kinds: Vec<&str> = shorts.iter().map(|(_, short)| kind(short)).collect();
    kinds.sort_unstable();
    kinds.dedup();
    let clauses: Vec<String> = shorts
        .iter()
        .map(|(name, short)| clause(name, short))
        .collect();
    let who = match named {
        Some(named) => named.to_owned(),
        None => String::from("every worker"),
    };
    Some(format!(
        "{who} lacks {}: {}",
        kinds.join(" or "),
        clauses.join("; ")
    ))
}

/// What a worker is short of, by kind alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Lacks {
    Processors,
    FreeMemory,
    PutAway,
    MayGive,
}

impl Lacks {
    fn of(short: &Short) -> Self {
        match short {
            Short::Processors { .. } => Self::Processors,
            Short::Memory { .. } => Self::FreeMemory,
            Short::PutAway { .. } => Self::PutAway,
            Short::MayGive { .. } => Self::MayGive,
        }
    }

    fn words(self, many: bool) -> &'static str {
        match (self, many) {
            (Self::Processors, false) => "lacks processors",
            (Self::Processors, true) => "lack processors",
            (Self::FreeMemory, false) => "lacks free memory",
            (Self::FreeMemory, true) => "lack free memory",
            (Self::PutAway, false) => "lacks memory with its put-away file",
            (Self::PutAway, true) => "lack memory with their put-away files",
            (Self::MayGive, false) => "lacks memory it may still give",
            (Self::MayGive, true) => "lack memory they may still give",
        }
    }
}

/// Why a machine has no room, as the record says it from the thirteenth
/// rules: which workers are short and of what, from the reckoning a refusal
/// is made from, and no figure that moves as machines run, so that the
/// words change only when what a worker is short of does. The first
/// [`SHORTS_NAMED`] workers by name, each kind once with the workers short of
/// it, and how many more:
/// "no worker has room for it: w1 and w2 lack memory they may still give,
/// w3 lacks free memory, and 4 more"; of a worker named,
/// "w2 has no room for it: it lacks free memory".
pub fn short_of_whom(
    state: &State,
    named: Option<&str>,
    not: Option<&str>,
    cpus: u32,
    more: u64,
    under: &Under,
) -> Option<String> {
    let shorts = shorts(state, named, not, cpus, more, under)?;
    if let Some(named) = named {
        let lacks: Vec<&str> = {
            let mut kinds: Vec<Lacks> = shorts.iter().map(|(_, short)| Lacks::of(short)).collect();
            kinds.sort_unstable();
            kinds.dedup();
            kinds.into_iter().map(|kind| kind.words(false)).collect()
        };
        return Some(format!(
            "{named} has no room for it: it {}",
            lacks.join(" and ")
        ));
    }
    let mut groups: Vec<(Lacks, Vec<&str>)> = Vec::new();
    for (name, short) in shorts.iter().take(SHORTS_NAMED) {
        let kind = Lacks::of(short);
        match groups.iter_mut().find(|(seen, _)| *seen == kind) {
            Some((_, names)) => names.push(name),
            None => groups.push((kind, vec![name])),
        }
    }
    let mut said: Vec<String> = groups
        .iter()
        .map(|(kind, names)| format!("{} {}", listed(names), kind.words(names.len() > 1)))
        .collect();
    if let Some(more) = shorts
        .len()
        .checked_sub(SHORTS_NAMED)
        .filter(|more| *more > 0)
    {
        said.push(format!("and {more} more"));
    }
    Some(format!("no worker has room for it: {}", said.join(", ")))
}

/// Names as a list: "a", "a and b", "a, b and c".
fn listed(names: &[&str]) -> String {
    match names.split_last() {
        None => String::new(),
        Some((last, [])) => (*last).to_owned(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

/// One worker's short, with its figures.
fn clause(name: &str, short: &Short) -> String {
    match *short {
        Short::Processors { has, needs } => {
            format!("{name} has {has} processors and the machine needs {needs}")
        }
        Short::Memory {
            free,
            total,
            needs,
            point,
        } => format!(
            "{name} has {} free of {} and the machine needs {}{}",
            gib(free),
            gib(total),
            gib(needs),
            of_the_point(point)
        ),
        Short::PutAway {
            given,
            kept,
            file,
            needs,
        } => format!(
            "{name} has given {} of the {} it lets its machines hold and its put-away file of {} and the machine needs {}",
            gib(given),
            gib(kept),
            gib(file),
            gib(needs)
        ),
        Short::MayGive {
            given,
            total,
            times,
            needs,
            point,
            under,
        } => {
            #[expect(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "bytes of memory are far below 2^53, and the most is never negative"
            )]
            let most = (total as f64 * times) as u64;
            format!(
                "{name} has given {}{} of the {} it may give ({} times {times}) and the machine needs {}{}",
                gib(given),
                of_its_points(under),
                gib(most),
                gib(total),
                gib(needs),
                of_the_point(point)
            )
        }
    }
}

/// What of a machine's need its point's memory is, from the thirteenth
/// rules, said after it: nothing when the point needs nothing more there.
fn of_the_point(point: u64) -> String {
    match point {
        0 => String::new(),
        point => format!(
            ", and the point it starts from needs {} more there",
            gib(point)
        ),
    }
}

/// What of a worker's given is the memory under its machines, from the
/// thirteenth rules, said after it: nothing when there is none.
fn of_its_points(under: u64) -> String {
    match under {
        0 => String::new(),
        under => format!(
            " ({} of it the memory of the points its machines start from)",
            gib(under)
        ),
    }
}

/// Bytes as GiB with one decimal.
fn gib(bytes: u64) -> String {
    #[expect(
        clippy::cast_precision_loss,
        reason = "bytes of memory are far below 2^53"
    )]
    let gib = bytes as f64 / f64::from(1u32 << 30);
    format!("{gib:.1} GiB")
}

fn room(state: &State, member: &proto::Member, need: &Need) -> Option<Room> {
    let name = member_name(member)?;
    if !takes_machines(member)
        || !takes(
            state,
            name,
            member,
            need.cpus,
            need.memory,
            &need.under,
            need.memo.as_deref(),
        )
    {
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
    match takes(state, worker, member, cpus, more, &Under::Nothing, None) {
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
fn by_architecture(state: &State, need: &Need) -> Option<model::Needs> {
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
fn why_not(state: &State, member: &proto::Member, need: &Need) -> &'static str {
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
    if room(state, member, &need.anywhere()).is_some() {
        return fabric_why(state, &[member], need, Of::Named);
    }
    "full"
}

/// The answer when no worker that covers a machine can take it, in a
/// cluster with workers that do not: the architecture, with the interrupt
/// controller when some worker of the architecture does not give it, and
/// why each worker that covers the machine cannot.
fn no_worker_of(state: &State, needs: model::Needs, need: &Need, not: Option<&str>) -> Refusal {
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

/// What a machine is made from, for placement's preference for a worker
/// that has all of what of it is pinned: the point it starts from, and its
/// disks.
#[derive(Debug, Clone, Copy, Default)]
pub struct MadeFrom<'a> {
    pub point: Option<&'a str>,
    pub disks: &'a [String],
}

impl MadeFrom<'_> {
    /// Nothing: a pick that prefers no worker for what it holds.
    pub const NOTHING: MadeFrom<'static> = MadeFrom {
        point: None,
        disks: &[],
    };
}

pub fn pick(
    state: &State,
    need: &Need,
    not: Option<&str>,
    from: MadeFrom<'_>,
) -> Result<String, Refusal> {
    let taking = state
        .table::<Members>()
        .by_in_order::<MemberTakingMachines>(true..=true);
    let candidates: Vec<(usize, &proto::Member)> = state
        .in_taken_order::<Members>(taking)
        .into_iter()
        .enumerate()
        .filter(|(_, member)| member_name(member) != not)
        .collect();
    let roomy: Vec<(usize, &proto::Member, Room)> = candidates
        .iter()
        .filter_map(|(at, member)| Some((*at, *member, room(state, member, need)?)))
        .collect();
    let wanted = match &need.memo {
        Some(memo) => super::pin::read_of(state, memo.pinned(state), from.point, from.disks),
        None => super::pin::pinned_read_by(state, from.point, from.disks),
    };
    let holding: Vec<(usize, &proto::Member, Room)> = match wanted.is_empty() {
        true => Vec::new(),
        false => roomy
            .iter()
            .filter(|(_, member, _)| super::pin::holds(state, member, &wanted))
            .copied()
            .collect(),
    };
    let picked = match holding.is_empty() {
        true => roomy,
        false => holding,
    }
    .into_iter()
    .min_by(|(a, _, one), (b, _, other)| before(*one, *other).then(a.cmp(b)))
    .and_then(|(_, member, _)| member_name(member).map(String::from));
    picked.ok_or_else(|| {
        if let Some(needs) = by_architecture(state, need) {
            return no_worker_of(state, needs, need, not);
        }
        let only_the_fabric = need.reach == Reach::Fabric
            && candidates
                .iter()
                .any(|(_, member)| room(state, member, &need.anywhere()).is_some());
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
fn only_the_fabric(state: &State, worker: &str, need: &Need) -> bool {
    need.reach == Reach::Fabric
        && worker_at(state, worker).is_ok_and(|member| {
            room(state, member, need).is_none() && room(state, member, &need.anywhere()).is_some()
        })
}

pub fn check(state: &State, worker: &str, need: &Need) -> Result<(), Refusal> {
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
        room(state, member, &need.anywhere()),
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
    need: &Need,
    disks: &[String],
    point: Option<&str>,
) -> Result<Placing, Refusal> {
    let from = MadeFrom { point, disks };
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
    near(state, given, need, where_open(state, disks()), from).map(Placing::On)
}

pub fn near(
    state: &State,
    given: &str,
    need: &Need,
    open: Option<String>,
    from: MadeFrom<'_>,
) -> Result<String, Refusal> {
    match open {
        Some(open) if given.is_empty() && check(state, &open, need).is_ok() => Ok(open),
        _ => on(state, given, need, None, from),
    }
}

pub fn on(
    state: &State,
    given: &str,
    need: &Need,
    not: Option<&str>,
    from: MadeFrom<'_>,
) -> Result<String, Refusal> {
    if given.is_empty() {
        return pick(state, need, not, from);
    }
    check(state, given, need)?;
    Ok(String::from(given))
}

pub fn capacity(state: &mut State, change: proto::Capacity) -> Applied {
    given(&change.node, "the worker whose room is told")?;
    worker_at(state, &change.node)?;
    let fourteenth = crate::rules::fourteenth(state);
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
        if fourteenth && change.memory_kept.is_some() {
            member.memory_kept = change.memory_kept;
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

#[cfg(test)]
#[path = "place/clause_tests.rs"]
mod clause_tests;
