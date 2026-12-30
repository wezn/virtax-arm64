//! Which outcomes depend on the order of the state's own lists. Over the
//! same_state test's generated logs, every change is applied to the state
//! as the log left it and again to the same state with one of its lists put
//! in another order (reversed, and shuffled by the seed), and once more with
//! every map built anew so that it iterates in another order. The outcome
//! and the state each version left are compared with the state's own lists
//! put in one order (`canonical_unordered`): a difference is a place where
//! where a thing sits in a list, not what the list holds, decides.
//!
//! A kind held as a table is put in another order the way its own writes
//! would: every row taken out, then put back in the other order. Those
//! writes are the reorder's, not the change's: what they touched is taken
//! before the change is applied, as a copy of the state starts with nothing
//! touched, so that a pass that looks only at what the change wrote looks at
//! the same rows in both versions.
//!
//! cargo run --release -p virtax-cluster --example order [STEPS [RULES...]]
//!
//! RULES are the rules the runs start at (5 when not given); each run
//! is sent the log the generator makes for its rules. A run at the fifth
//! rules or later has its tables in key order from the start, so a kind put
//! in another order by its own writes stands where it stood: only the kinds
//! whose order waits for a carrier, and the ordered kinds, can show.
//!
//! It prints, for each kind of change and each list, how many of the changes
//! tried came out otherwise, with the first such change, and the lists that
//! never decided anything. How many were tried grows with the generator of
//! the tree it is built in, so it is written apart, to standard error: what
//! it writes to standard output is what two builds compare. Its test (`cargo
//! test -p virtax-cluster --example order`) runs a few seeds briefly, so that
//! a build where it cannot run fails: seeds whose first changes hold two rows
//! of every held kind.

#![allow(
    deprecated,
    reason = "a tool that puts the agreed state's own lists in other orders"
)]

#[allow(
    dead_code,
    reason = "the harness's adapter: this tool uses only its writing out"
)]
#[path = "../tests/same_state/adapter.rs"]
mod adapter;
#[path = "../tests/same_state/canonical.rs"]
mod canonical;
#[path = "../tests/same_state/generator.rs"]
mod generator;

use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto;
use virtax_cluster::state::{Field, PoolPlaces, Regions, State, Tables};
use virtax_machine::proto as model;

const SEEDS: [u64; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
const RULES: [u32; 1] = [5];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum How {
    Reversed,
    Shuffled,
    MapsAnew,
}

/// The rest's own lists, by field. The kinds held as tables are the
/// state's own list of them ([`Tables::FIELDS`]), each reached by its field
/// and put in another order by its own writes ([`State::put_again`]): a kind
/// that becomes a table only leaves this list.
macro_rules! lists {
    (rest: $($list:ident),* $(,)?) => {
        const REST: &[&str] = &[$(stringify!($list),)*];

        fn length(state: &State, list: &str) -> usize {
            if let Some(rows) = state.rows_of(list) {
                return rows;
            }
            match list {
                $(stringify!($list) => state.$list.len(),)*
                _ => 0,
            }
        }

        fn reorder(state: &mut State, list: &str, how: How, dice: &mut u64) {
            if let Some(rows) = state.rows_of(list) {
                let mut order: Vec<usize> = (0..rows).collect();
                reordered(&mut order, how, dice);
                if list == <Regions as Field>::FIELD {
                    order = in_groups(state, &order);
                }
                let places = list == <PoolPlaces as Field>::FIELD;
                if places {
                    order = firsts_first(state, &order);
                }
                assert_eq!(
                    state.put_again(list, &order),
                    Some(true),
                    "the kind held under {list} cannot be put in another order by its own writes"
                );
                return;
            }
            match list {
                $(stringify!($list) => reordered(&mut state.$list, how, dice),)*
                _ => {}
            }
        }
    };
}

/// The lists in the order the agreed state declares its fields, whether a
/// kind is in the rest or held as a table, so that every list draws the same
/// dice before and after a kind becomes a table, and two builds' runs can be
/// compared line by line.
fn lists() -> Vec<&'static str> {
    proto::STATE_FIELDS
        .iter()
        .filter_map(|(field, _)| {
            REST.iter()
                .chain(Tables::FIELDS)
                .filter(|name| {
                    !MAPS.contains(name) && !virtax_cluster::state::KEPT_BESIDE.contains(name)
                })
                .find(|name| *name == field)
                .copied()
        })
        .collect()
}

/// The agreed state's maps, held as tables whose rows stand in key order:
/// no order of theirs is tried one by one, and all of them are put again by
/// their own writes together, as "(maps)". That try cannot change their
/// order, since a table in key order puts its rows back where they were: it
/// stays to show that no hash order is left for an outcome to depend on.
const MAPS: &[&str] = &[
    "control_builds",
    "carried",
    "point_on",
    "pools",
    "pool_sizes",
    "called_off",
    "asked_on",
    "control_applies",
];

lists!(
    rest:
);

/// `order` with each machine's regions kept together and in their own
/// order, the machines in the order `order` first names one of theirs. A
/// machine's regions are only ever written as one group in the order of
/// its report, so a state whose machine has them in another order is one
/// no write makes, and taken in again it numbers them otherwise: what the
/// order of the groups decides is what is tried. The dice are drawn as for
/// any list as long.
fn in_groups(state: &State, order: &[usize]) -> Vec<usize> {
    let machines: Vec<&str> = state
        .table::<Regions>()
        .in_order()
        .map(|row| row.region.machine.as_str())
        .collect();
    let mut groups: Vec<&str> = Vec::new();
    for at in order {
        if !groups.contains(&machines[*at]) {
            groups.push(machines[*at]);
        }
    }
    groups
        .into_iter()
        .flat_map(|machine| {
            machines
                .iter()
                .enumerate()
                .filter(move |(_, of)| **of == machine)
                .map(|(at, _)| at)
        })
        .collect()
}

/// `order` with each place's listings kept together and in their own
/// order, the places in the order `order` first names one of their
/// listings. From the fifth rules a place is what its first listing says
/// (its run), and no write lists a place again, so a state that lists a
/// place first where it was listed later is one no write makes there: what
/// the order of the places decides is what is tried. The dice are drawn as
/// for any list as long.
fn firsts_first(state: &State, order: &[usize]) -> Vec<usize> {
    let places: Vec<(&str, u64)> = state
        .segments()
        .iter()
        .map(|place| (place.on.as_str(), place.at))
        .collect();
    let mut groups: Vec<(&str, u64)> = Vec::new();
    for at in order {
        if !groups.contains(&places[*at]) {
            groups.push(places[*at]);
        }
    }
    groups
        .into_iter()
        .flat_map(|place| {
            places
                .iter()
                .enumerate()
                .filter(move |(_, of)| **of == place)
                .map(|(at, _)| at)
        })
        .collect()
}

fn reordered<T>(items: &mut [T], how: How, dice: &mut u64) {
    match how {
        How::Reversed => items.reverse(),
        How::Shuffled => {
            for at in (1..items.len()).rev() {
                *dice ^= *dice << 13;
                *dice ^= *dice >> 7;
                *dice ^= *dice << 17;
                let other = (*dice % (at as u64 + 1)) as usize;
                items.swap(at, other);
            }
        }
        How::MapsAnew => {}
    }
}

/// Every map's rows taken out and put back by their own writes: in key
/// order, whatever order they are put in.
fn maps_anew(state: &mut State) {
    for map in MAPS {
        let order: Vec<usize> = (0..state.rows_of(map).unwrap_or(0)).collect();
        assert_eq!(
            state.put_again(map, &order),
            Some(true),
            "the map {map} is put again by its own writes"
        );
    }
}

/// The most rows any map has.
fn maps(state: &State) -> usize {
    MAPS.iter()
        .filter_map(|map| state.rows_of(map))
        .max()
        .unwrap_or(0)
}

fn kind(change: &proto::Change) -> String {
    let name = |debug: String| {
        debug
            .trim_start_matches("Some(")
            .split(['(', ' ', '{'])
            .next()
            .unwrap_or_default()
            .to_owned()
    };
    match &change.change {
        Some(proto::change::Change::Reported(reported)) => {
            format!("Reported::{}", name(format!("{:?}", reported.reported)))
        }
        other => name(format!("{other:?}")),
    }
}

/// The whole outcome, written out the one way.
fn told(shape: &canonical::Shape, outcome: &Outcome) -> [u8; 32] {
    let mut said = Sha256::new();
    match outcome {
        Outcome::Done(answer) => {
            said.update(answer.type_name.as_bytes());
            said.update(canonical::canonical_message(
                shape,
                &answer.type_name,
                &answer.bytes,
            ));
        }
        Outcome::Refused(refusal) => {
            said.update(refusal.reason.as_bytes());
            said.update(refusal.detail_type.as_bytes());
            said.update(canonical::canonical_message(
                shape,
                &refusal.detail_type,
                &refusal.detail,
            ));
        }
    }
    said.finalize().into()
}

/// For each (kind of change, list, how): changes tried, outcomes that came
/// out otherwise, states that came out otherwise, and the first such change.
type Tally = BTreeMap<(String, &'static str, How), (usize, usize, usize, Option<String>)>;

fn run(
    shape: &canonical::Shape,
    unordered: &canonical::Shape,
    seed: u64,
    rules: u32,
    steps: usize,
) -> Tally {
    let mut tally = Tally::new();
    let mut state = adapter::hold_whole(&generator::start(rules, seed));
    let mut dice = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let generated = generator::generated(seed, steps, rules);
    for (at, change) in generated.into_iter().enumerate() {
        let mut after = state.clone();
        let outcome = apply_to(&mut after, change.clone());
        let want = (
            told(shape, &outcome),
            canonical::canonical_unordered(unordered, &adapter::whole(&after)),
        );
        let kind = kind(&change);
        let mut tries: Vec<(&'static str, How)> = Vec::new();
        for list in lists() {
            if length(&state, list) >= 2 {
                tries.push((list, How::Reversed));
                tries.push((list, How::Shuffled));
            }
        }
        if maps(&state) >= 2 {
            tries.push(("(maps)", How::MapsAnew));
        }
        for (list, how) in tries {
            let mut other = state.clone();
            match how {
                How::MapsAnew => maps_anew(&mut other),
                _ => reorder(&mut other, list, how, &mut dice),
            }
            let _ = other.take_touched();
            let outcome = apply_to(&mut other, change.clone());
            let told_differs = told(shape, &outcome) != want.0;
            let state_differs =
                canonical::canonical_unordered(unordered, &adapter::whole(&other)) != want.1;
            let entry = tally.entry((kind.clone(), list, how)).or_default();
            entry.0 += 1;
            entry.1 += usize::from(told_differs);
            entry.2 += usize::from(state_differs);
            if (told_differs || state_differs) && entry.3.is_none() {
                entry.3 = Some(format!("seed {seed}, rules {rules}, change {at}"));
            }
        }
        state = after;
    }
    tally
}

fn tallied(seeds: &[u64], rules: &[u32], steps: usize) -> Tally {
    let shape = canonical::Shape::of(&canonical::descriptors());
    let unordered = shape.unordered();
    let _ = model::Phase::Running;
    let tallies: Vec<Tally> = std::thread::scope(|scope| {
        let (shape, unordered) = (&shape, &unordered);
        let started: Vec<_> = seeds
            .iter()
            .flat_map(|seed| rules.iter().map(move |rules| (*seed, *rules)))
            .map(|(seed, rules)| scope.spawn(move || run(shape, unordered, seed, rules, steps)))
            .collect();
        started
            .into_iter()
            .map(|run| run.join().expect("a run"))
            .collect()
    });
    let mut all = Tally::new();
    for tally in tallies {
        for (key, (tried, told, state, first)) in tally {
            let entry = all.entry(key).or_default();
            entry.0 += tried;
            entry.1 += told;
            entry.2 += state;
            if entry.3.is_none() {
                entry.3 = first;
            }
        }
    }
    all
}

fn main() {
    let steps: usize = std::env::args()
        .nth(1)
        .and_then(|steps| steps.parse().ok())
        .unwrap_or(1_500);
    let rules: Vec<u32> = std::env::args()
        .skip(2)
        .map(|rules| rules.parse().expect("a number of rules"))
        .collect();
    let rules = match rules.is_empty() {
        true => RULES.to_vec(),
        false => rules,
    };
    let all = tallied(&SEEDS, &rules, steps);
    let mut deciding: BTreeSet<&'static str> = BTreeSet::new();
    let mut tried_lists: BTreeSet<&'static str> = BTreeSet::new();
    println!("change kind | list | how | outcome otherwise | state otherwise | first");
    eprintln!("change kind | list | how | tried");
    for ((kind, list, how), (tried, told, state, first)) in &all {
        tried_lists.insert(list);
        if *told + *state > 0 {
            deciding.insert(list);
            println!(
                "{kind} | {list} | {how:?} | {told} | {state} | {}",
                first.as_deref().unwrap_or_default()
            );
            eprintln!("{kind} | {list} | {how:?} | {tried}");
        }
    }
    let never: Vec<&&str> = tried_lists.difference(&deciding).collect();
    let untried: Vec<&str> = lists()
        .into_iter()
        .filter(|list| !tried_lists.contains(list))
        .collect();
    println!("lists whose order decided nothing: {never:?}");
    println!("lists never long enough to try: {untried:?}");
}

#[cfg(test)]
mod tests {
    use virtax_cluster::proto;
    use virtax_cluster::state::Tables;

    /// Kinds written only from the ninth rules, which no log of this run
    /// reaches: they stand in key order, as every kind does from the fifth.
    const FROM_THE_NINTH_RULES: &[&str] = &["pins_held", "waiting_said"];

    #[test]
    fn the_order_run_runs_and_reorders_every_held_kind() {
        let all = super::tallied(&[5, 7, 29, 74, 141, 172, 333, 364], &[5], 300);
        let tried: usize = all.values().map(|(tried, ..)| tried).sum();
        assert!(tried > 1_000, "the order run tried {tried} reorders");
        let maps_tried = all.keys().any(|(_, list, _)| *list == "(maps)");
        for held in proto::HELD_FIELDS
            .iter()
            .chain(Tables::FIELDS)
            .filter(|held| !virtax_cluster::state::KEPT_BESIDE.contains(held))
            .filter(|held| !FROM_THE_NINTH_RULES.contains(held))
        {
            let reordered = all.keys().any(|(_, list, _)| list == held)
                || (super::MAPS.contains(held) && maps_tried);
            assert!(
                reordered,
                "{held} is held but never reordered: give this test a seed or a length that holds two of its rows"
            );
        }
    }

    /// At the fifth rules a kind held as a table stands in key order, so
    /// its own writes in another order leave it where it stood: no held
    /// kind decides anything but those whose order waits for a carrier and
    /// the ordered kinds, whose writes in another order are things taken in
    /// in another order, which the order kept beside them carries.
    #[test]
    fn at_the_fifth_rules_no_held_kind_decides_but_those_that_wait() {
        let all = super::tallied(&[7], &[5], 120);
        let deciding: Vec<&str> = all
            .iter()
            .filter(|(_, (_, told, state, _))| told + state > 0)
            .map(|((_, list, _), _)| *list)
            .filter(|list| Tables::FIELDS.contains(list))
            .filter(|list| {
                !virtax_cluster::rules::fifth::WAITING
                    .iter()
                    .any(|waiting| waiting.kind == *list)
            })
            .filter(|list| !virtax_cluster::state::ORDERED.contains(list))
            .collect();
        assert!(deciding.is_empty(), "{deciding:?}");
        assert!(
            all.keys().any(|(_, list, _)| *list == "making"),
            "making was reordered"
        );
    }
}
