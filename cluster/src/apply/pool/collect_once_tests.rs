#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;
use crate::apply::held;
use crate::apply::{SETTLE, applied};
use crate::state::{Machines, Table};
use proto::change::Change;
use proto::reported::Reported;
use virtax_machine::proto as model;
use virtax_machine::proto::Phase;

/// The collection as it was at f18a98c6, before it skipped what is empty and
/// asked each layer once: the reference the cheaper one is compared against.
fn collected_at_f18a98c6(held: &mut State, members: &HashSet<String>) -> Vec<LayerWrite> {
    let mut listed: Vec<proto::Segment> = held.segments().iter().cloned().collect();
    let places: &mut [proto::Segment] = &mut listed;
    let carried: Vec<String> = held
        .table::<Carried>()
        .in_order()
        .map(|row| row.hidden.clone())
        .collect();
    let unready: HashSet<String, Quickly> = held
        .table::<Points>()
        .in_order()
        .filter(|point| !point.ready)
        .map(|point| point.id.clone())
        .collect();
    let gone: Vec<String> = held
        .table::<PointsOn>()
        .in_order()
        .map(|row| row.point.clone())
        .filter(|point| !unready.contains(point))
        .collect();
    for point in gone {
        held.delete::<PointsOn>(&point);
    }
    let known = held.table::<Points>().clone();
    let points: HashSet<&str, Quickly> = known
        .in_order()
        .map(|point| point.id.as_str())
        .chain(carried.iter().map(String::as_str))
        .collect();
    let made = held.table::<Machines>().clone();
    let machines: HashSet<&str, Quickly> =
        made.in_order().map(|machine| machine.id.as_str()).collect();
    let carried_on: HashSet<&str, Quickly> = made
        .in_order()
        .filter_map(|machine| machine.from.as_deref())
        .collect();
    let moving = made.in_order().any(|machine| machine.moving.is_some());
    let gone: Vec<String> = held
        .table::<Taken>()
        .in_order()
        .filter(|taken| {
            !(points.contains(taken.point.as_str())
                || (moving && taken.machine.is_empty())
                || (!taken.machine.is_empty() && machines.contains(taken.machine.as_str()))
                || carried_on.contains(taken.point.as_str()))
        })
        .map(|taken| taken.point.clone())
        .collect();
    for point in gone {
        held.delete::<Taken>(&point);
    }
    crate::apply::images::settle(held);
    crate::apply::images::forget_unmade(held);
    let layers = held.table::<Layers>().clone();
    let referenced = Walked::of(held, &carried);
    let mut last: Option<(proto::StoredLayerName, bool)> = None;
    let mut holds = |layer: &proto::StoredLayerName| match &last {
        Some((seen, held)) if seen == layer => *held,
        _ => {
            let held = referenced.holds(layer);
            last = Some((layer.clone(), held));
            held
        }
    };
    for segment in places.iter_mut() {
        let free = match &segment.r#use {
            Some(Use::Sealed(sealed)) => sealed.layer.as_ref().is_some_and(|layer| !holds(layer)),
            Some(Use::Held(held)) => held.layer.as_ref().is_some_and(|layer| {
                !holds(layer) && (!members.contains(held.by.as_str()) || named_first(layer))
            }),
            Some(Use::Free(_)) | None => false,
        };
        if free {
            segment.r#use = Some(Use::Free(proto::segment::Free {}));
        }
    }
    let used = used_at_f18a98c6(places, &layers, &referenced);
    let written: Vec<LayerWrite> = layers
        .in_order()
        .zip(used)
        .filter_map(|(known, used)| {
            let Some(layer) = known.layer.as_ref() else {
                return Some(LayerWrite::Delete(LayerKey::of(None)));
            };
            if used || referenced.holds(layer) {
                return None;
            }
            match known.here.is_empty() {
                true => Some(LayerWrite::Delete(LayerKey::named(layer))),
                false => Some(LayerWrite::NotWhole(LayerKey::named(layer))),
            }
        })
        .collect();
    held.list_places_anew(listed);
    written
}

/// [`collected_at_f18a98c6`], its writes to the stored layers made.
fn collect_at_f18a98c6(state: &mut State, members: &HashSet<String>) {
    let written = collected_at_f18a98c6(state, members);
    for write in written {
        match write {
            LayerWrite::Delete(key) => {
                state.delete::<Layers>(&key);
            }
            LayerWrite::NotWhole(key) => {
                state.update::<Layers, _>(&key, |known| known.whole = false);
            }
        }
    }
}

fn used_at_f18a98c6(
    places: &[proto::Segment],
    layers: &Table<Layers>,
    referenced: &Walked,
) -> Vec<bool> {
    let mut asked: HashMap<&proto::StoredLayerName, bool, Quickly> = layers
        .in_order()
        .filter_map(|known| known.layer.as_ref())
        .filter(|layer| !referenced.holds(layer))
        .map(|layer| (layer, false))
        .collect();
    if !asked.is_empty() {
        for layer in places.iter().filter_map(layer_of) {
            if let Some(found) = asked.get_mut(layer) {
                *found = true;
            }
        }
    }
    layers
        .in_order()
        .map(|known| {
            known
                .layer
                .as_ref()
                .is_some_and(|layer| asked.get(layer) == Some(&true))
        })
        .collect()
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides.max(1)
    }

    fn below(&mut self, count: usize) -> usize {
        usize::try_from(self.roll(count as u64)).expect("small")
    }
}

/// What the run saw: how often each path of the collection was taken.
#[derive(Default, Debug)]
struct Seen {
    changes: u64,
    taken_empty: u64,
    taken_kept: u64,
    unreferenced_layer: u64,
    changed: u64,
}

/// Applies `change` as [`crate::apply::apply_to`] does, but runs both
/// collections on the state the passes before the collection leave, and
/// fails when they differ.
fn step(state: &mut State, change: Change, seen: &mut Seen, case: &str) {
    if applied(state, change).is_err() {
        return;
    }
    let (_, passes) = SETTLE
        .split_last()
        .expect("the collection is the last pass");
    for (_, pass) in passes {
        pass(state);
    }
    let members: HashSet<String> = state
        .table::<crate::state::Members>()
        .in_order()
        .filter_map(crate::state::member_name)
        .map(String::from)
        .collect();
    let mut before = state.clone();
    collect_at_f18a98c6(&mut before, &members);
    let start = state.clone();
    collect(state);
    let now = state.clone();
    assert!(
        now == before,
        "{case}: the collection leaves the state as before"
    );
    seen.changes += 1;
    seen.taken_empty += u64::from(start.table::<Taken>().is_empty());
    seen.taken_kept += u64::from(!now.table::<Taken>().is_empty());
    let carried: Vec<String> = start
        .table::<Carried>()
        .in_order()
        .map(|row| row.hidden.clone())
        .collect();
    let referenced = Walked::of(&start, &carried);
    let counted = Referenced::of(&start);
    for layer in crate::apply::listed_layers(&start)
        .into_iter()
        .filter_map(|known| known.layer.as_ref())
        .chain(start.segments().iter().filter_map(layer_of))
    {
        assert_eq!(
            counted.holds(layer),
            referenced.holds(layer),
            "{case}: the derived count refers to {layer:?} as the walk does"
        );
    }
    seen.unreferenced_layer += u64::from(
        crate::apply::listed_layers(&start)
            .into_iter()
            .filter_map(|known| known.layer.as_ref())
            .any(|layer| !referenced.holds(layer)),
    );
    seen.changed += u64::from(now != start);
    *state = now;
}

fn reported(reported: Reported) -> Change {
    Change::Reported(proto::Reported {
        reported: Some(reported),
        ..Default::default()
    })
}

fn memory(name: String) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Memory(name)),
    }
}

fn disk_layer(name: String) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Disk(name)),
    }
}

fn granted(at: u64, to: proto::StoredLayerName) -> Change {
    reported(Reported::Granted(proto::reported::Granted {
        runs: Vec::new(),
        granted: Some(proto::Segment {
            on: String::from("pool-a"),
            at,
            r#use: None,
        }),
        to: Some(to),
        by: String::from("w1"),
        also: Vec::new(),
    }))
}

fn region(layers: Vec<String>) -> proto::MemoryRegion {
    proto::MemoryRegion {
        at: 0,
        size: 1 << 20,
        layers,
    }
}

fn transition(machine: &str, to: Phase) -> Change {
    reported(Reported::Transition(proto::Transition {
        machine: String::from(machine),
        to: to as i32,
        on: String::from("w1"),
    }))
}

fn made(n: u64) -> [Change; 4] {
    let disk = format!("d{n}");
    [
        Change::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        }),
        reported(Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        })),
        Change::CreateMachine(proto::CreateMachine {
            id: format!("m{n}"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk,
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 20,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        }),
        transition(&format!("m{n}"), Phase::Running),
    ]
}

fn joined(state: &mut State, seen: &mut Seen) {
    step(
        state,
        Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.9.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        }),
        seen,
        "join",
    );
    step(
        state,
        Change::Capacity(proto::Capacity {
            node: String::from("w1"),
            cpus: 100_000,
            memory_total: 1 << 50,
            ..Default::default()
        }),
        seen,
        "capacity",
    );
}

/// One change of the run, picked at random among making, granting, regions,
/// points taken, hibernating and waking, stopping and removing.
fn next(state: &State, dice: &mut Dice, made_so_far: &mut u64) -> Vec<Change> {
    let machine = (!state.table::<Machines>().is_empty())
        .then(|| held::machine(state, dice.below(state.table::<Machines>().len())).id);
    let memory_name = format!("mem{}", dice.roll(12));
    let at = dice.roll(4_096) << 26;
    match (dice.roll(12), machine) {
        (0 | 1, _) | (_, None) => {
            *made_so_far += 1;
            made(*made_so_far).to_vec()
        }
        (2, _) => vec![granted(at, memory(memory_name))],
        (3, _) => vec![granted(
            at,
            disk_layer(format!("d{}-live", dice.roll(*made_so_far + 2))),
        )],
        (4, Some(machine)) => vec![reported(Reported::Regions(proto::Regions {
            machine,
            are: vec![region(vec![memory_name])],
            ..Default::default()
        }))],
        (5, Some(machine)) => vec![
            Change::HibernateMachine(proto::HibernateMachine {
                machine: machine.clone(),
            }),
            reported(Reported::Taken(proto::TakenHere {
                point: format!("{machine}.{}", dice.roll(3)),
                of: Some(proto::Taken {
                    memory: vec![region(vec![memory_name])],
                    disks: Vec::new(),
                }),
                machine: String::new(),
            })),
        ],
        (6, Some(machine)) => vec![transition(&machine, Phase::Hibernated)],
        (7, Some(machine)) => vec![
            Change::WakeMachine(proto::WakeMachine {
                machine: machine.clone(),
                ..Default::default()
            }),
            transition(&machine, Phase::Running),
        ],
        (8, _) => vec![reported(Reported::Whole(memory(memory_name)))],
        (9, Some(machine)) => vec![
            Change::StopMachine(proto::StopMachine {
                machine: machine.clone(),
                force: true,
                grace: 0,
            }),
            transition(&machine, Phase::Stopped),
            Change::RemoveMachine(proto::RemoveMachine {
                machine: machine.clone(),
            }),
            Change::RemoveDisk(proto::RemoveDisk {
                disk: machine.replacen('m', "d", 1),
            }),
        ],
        (10, Some(machine)) => vec![transition(&machine, Phase::Stopped)],
        (_, Some(machine)) => vec![reported(Reported::Taken(proto::TakenHere {
            point: format!("p{}", dice.roll(4)),
            of: Some(proto::Taken {
                memory: vec![region(vec![memory_name])],
                disks: Vec::new(),
            }),
            machine,
        }))],
    }
}

#[test]
fn over_a_random_run_of_changes_the_collection_leaves_every_state_as_f18a98c6_did() {
    for seed in 1..=3 {
        let mut dice = Dice(seed);
        let mut state = State::from(proto::State::default());
        let mut seen = Seen::default();
        joined(&mut state, &mut seen);
        let mut made_so_far = 0;
        for at in 0..2_000 {
            for change in next(&state, &mut dice, &mut made_so_far) {
                step(
                    &mut state,
                    change,
                    &mut seen,
                    &format!("seed {seed}, step {at}"),
                );
            }
        }
        assert!(
            seen.changes > 3_000
                && seen.taken_empty > 20
                && seen.taken_kept > 100
                && seen.unreferenced_layer > 100
                && seen.changed > 100,
            "seed {seed}: every path of the collection was taken: {seen:?}"
        );
    }
}

#[test]
fn a_state_with_nothing_taken_and_every_layer_referenced_is_collected_as_before() {
    let mut state = State::from(proto::State::default());
    let mut seen = Seen::default();
    joined(&mut state, &mut seen);
    for n in 0..20 {
        for change in made(n) {
            step(&mut state, change, &mut seen, "made");
        }
        step(
            &mut state,
            granted(n << 26, disk_layer(format!("d{n}-live"))),
            &mut seen,
            "granted",
        );
    }
    assert!(state.table::<Taken>().is_empty() && state.table::<PointsOn>().is_empty());
    assert_eq!(seen.unreferenced_layer, 0, "every layer is referenced");
    assert_eq!(
        state.table::<Layers>().len(),
        40,
        "both layers of every disk are kept"
    );
}

/// Which stored layers some row refers to, found by walking every kind that
/// can: the collection's way before it read the state's derived count, kept
/// as the oracle the count is held to.
pub(super) struct Walked<'a> {
    disks: HashSet<&'a str>,
    images: &'a crate::state::Table<crate::state::Images>,
    memory: HashSet<&'a str>,
    states: HashSet<&'a str>,
}

impl<'a> Walked<'a> {
    pub(super) fn of(state: &'a State, hidden: &'a [String]) -> Self {
        let taken = state.table::<Taken>();
        let disks = state
            .table::<crate::state::Volumes>()
            .in_order()
            .flat_map(|volume| volume.chain.iter().map(|layer| layer.layer.as_str()))
            .collect();
        let memory = taken
            .in_order()
            .filter_map(|taken| taken.taken.as_ref())
            .flat_map(|made| made.memory.iter())
            .flat_map(|region| region.layers.iter().map(String::as_str))
            .chain(
                state
                    .table::<crate::state::Regions>()
                    .in_order()
                    .flat_map(|row| row.region.layers.iter().map(String::as_str)),
            )
            .collect();
        let states = state
            .table::<Points>()
            .in_order()
            .map(|point| point.id.as_str())
            .chain(taken.in_order().map(|taken| taken.point.as_str()))
            .chain(hidden.iter().map(String::as_str))
            .collect();
        Self {
            disks,
            images: state.table::<crate::state::Images>(),
            memory,
            states,
        }
    }

    pub(super) fn holds(&self, layer: &proto::StoredLayerName) -> bool {
        match layer.name.as_ref() {
            Some(Name::Disk(name)) => self.disks.contains(name.as_str()) || self.images.names(name),
            Some(Name::Memory(name)) => self.memory.contains(name.as_str()),
            Some(Name::State(point)) => self.states.contains(point.as_str()),
            None => true,
        }
    }
}
