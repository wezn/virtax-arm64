//! From the thirteenth rules placement counts what is under a machine: on a
//! worker that puts no memory away a machine is given its own memory and
//! beside it every layer of memory under it; a layer several machines
//! counted on that worker have under them is counted once; both of
//! placement's sizes count it; a worker that puts memory away is counted as
//! before. Below the thirteenth nothing of it is counted.

#![allow(deprecated, reason = "tests build agreed states whole")]

use super::place::{self, Need, Reach, Short, Under};
use super::*;
use crate::proto::stored_layer_name::Name;
use crate::state::maps::Pool;

const GIB: u64 = 1 << 30;
const SEGMENT: u64 = 64 << 20;
const W: &str = "w1";

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

/// A worker of `total` bytes, `in_use` of them in use, that may give its
/// memory once over, putting memory away when `away`.
fn worker(state: &mut State, total: u64, in_use: u64, away: bool) {
    let joined = apply_to(
        state,
        proto::Change {
            change: Some(proto::change::Change::Join(proto::JoinNode {
                name: String::from(W),
                at: String::from("10.0.0.9"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    assert!(matches!(joined, Outcome::Done(_)), "{joined:?}");
    let _ = state.update::<Members, _>(&String::from(W), |member| {
        member.cpus = Some(8);
        member.memory_total = Some(total);
        member.memory_in_use = Some(in_use);
        member.overcommit = Some(proto::Overcommit {
            most: Some(proto::overcommit::Most::Times(1.0)),
        });
        member.put_away_room = away.then_some(GIB);
        member.memory_put_away = away.then_some(0);
    });
    let Ok(_) = state.put::<Pools>(Pool::new(
        String::from(W),
        proto::WorkerPool {
            stretches: Vec::new(),
            segment: SEGMENT,
        },
    ));
}

fn memory(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Memory(String::from(name))),
    }
}

/// The pool's places for each of `layers`, of `bytes` each.
fn places(state: &mut State, layers: &[(&str, u64)]) {
    let mut at = 0;
    let mut listed = Vec::new();
    for (name, bytes) in layers {
        for _ in 0..bytes / SEGMENT {
            listed.push(proto::Segment {
                on: String::from("pool"),
                at,
                r#use: Some(proto::segment::Use::Sealed(proto::segment::Sealed {
                    layer: Some(memory(name)),
                })),
            });
            at += SEGMENT;
        }
    }
    state.list_places_anew(listed);
}

/// A point taken whose memory is one region over `layers`.
fn point(state: &mut State, id: &str, layers: &[&str]) {
    let Ok(_) = state.put::<Taken>(proto::PointTaken {
        point: String::from(id),
        taken: Some(proto::Taken {
            memory: vec![proto::MemoryRegion {
                at: 0,
                size: 8 * GIB,
                layers: layers.iter().map(|layer| String::from(*layer)).collect(),
            }],
            disks: Vec::new(),
        }),
        kept: true,
        machine: String::new(),
    });
}

/// A machine of `memory` bytes on the worker, wanted running, carried on
/// from `from` when it names a point.
fn machine(state: &mut State, id: &str, memory: u64, from: Option<&str>) {
    let mut placed = proto::Placed {
        id: String::from(id),
        shape: Some(model::Shape {
            cpus: 1,
            memory,
            ..Default::default()
        }),
        on: Some(String::from(W)),
        from: from.map(String::from),
        ..Default::default()
    };
    placed.set_wanted(Phase::Running);
    placed.set_phase(Phase::Running);
    let Ok(_) = state.put::<Machines>(placed);
}

fn need(memory: u64, under: Under) -> Need {
    Need {
        cpus: 1,
        memory,
        reach: Reach::Anywhere,
        needs: None,
        under,
        memo: None,
    }
}

fn takes(state: &State, memory: u64, under: Under) -> bool {
    place::check(state, W, &need(memory, under)).is_ok()
}

fn short(state: &State, memory: u64, under: Under) -> Option<Short> {
    let member = state
        .table::<Members>()
        .get(&String::from(W))
        .cloned()
        .expect("the worker is there");
    place::short_of(state, W, &member, 1, memory, &under)
}

/// A worker of 8 GiB with a machine of 2 GiB on it, carried on from a point
/// of 2 GiB; a point of 3 GiB beside, and a third of 1 GiB taken of the
/// first machine over the first point's layer.
fn bench(rules: u32, away: bool) -> State {
    let mut state = at(rules);
    worker(&mut state, 8 * GIB, 0, away);
    places(
        &mut state,
        &[("lyr-p", 2 * GIB), ("lyr-q", 3 * GIB), ("lyr-r", GIB)],
    );
    point(&mut state, "pnt-p", &["lyr-p"]);
    point(&mut state, "pnt-q", &["lyr-q"]);
    point(&mut state, "pnt-r", &["lyr-p", "lyr-r"]);
    machine(&mut state, "mch-1", 2 * GIB, Some("pnt-p"));
    state
}

#[test]
fn from_the_thirteenth_rules_the_point_under_a_machine_counts_beside_its_own_memory() {
    let twelfth = bench(12, false);
    assert!(
        takes(&twelfth, 2 * GIB, Under::Point(String::from("pnt-q"))),
        "below the thirteenth only machines' own memory counts: 2 + 2 of 8"
    );
    let thirteenth = bench(13, false);
    assert!(
        !takes(&thirteenth, 2 * GIB, Under::Point(String::from("pnt-q"))),
        "2 + 2 under it, and 2 + 3 under the new one: 9 of 8"
    );
    assert_eq!(
        short(&thirteenth, 2 * GIB, Under::Point(String::from("pnt-q"))),
        Some(Short::MayGive {
            given: 4 * GIB,
            total: 8 * GIB,
            times: 1.0,
            needs: 5 * GIB,
            point: 3 * GIB,
            under: 2 * GIB,
        }),
        "the words say what the point needs there, through the one reckoning"
    );
    assert!(
        takes(&thirteenth, 2 * GIB, Under::Nothing),
        "a machine started from nothing: 4 + 2 of 8"
    );
}

#[test]
fn a_layer_several_machines_have_under_them_on_one_worker_is_counted_once() {
    let state = bench(13, false);
    assert!(
        takes(&state, 4 * GIB, Under::Point(String::from("pnt-p"))),
        "a second fork of the same point shares its layer: 4 + 4 of 8"
    );
    assert_eq!(
        short(&state, 4 * GIB, Under::Point(String::from("pnt-r"))),
        Some(Short::MayGive {
            given: 4 * GIB,
            total: 8 * GIB,
            times: 1.0,
            needs: 5 * GIB,
            point: GIB,
            under: 2 * GIB,
        }),
        "a point taken over the first: only its own layer is more"
    );
}

#[test]
fn a_worker_that_puts_memory_away_is_counted_as_before() {
    let state = bench(13, true);
    assert!(takes(&state, 2 * GIB, Under::Point(String::from("pnt-q"))));
    assert_eq!(
        short(&state, 7 * GIB, Under::Point(String::from("pnt-q"))),
        Some(Short::MayGive {
            given: 2 * GIB,
            total: 8 * GIB,
            times: 1.0,
            needs: 7 * GIB,
            point: 0,
            under: 0,
        })
    );
}

#[test]
fn a_layer_the_worker_already_has_is_not_counted_again_against_its_free_memory() {
    let mut state = at(13);
    worker(&mut state, 8 * GIB, 5 * GIB, false);
    places(&mut state, &[("lyr-q", 2 * GIB)]);
    point(&mut state, "pnt-q", &["lyr-q"]);
    assert_eq!(
        short(&state, 2 * GIB, Under::Point(String::from("pnt-q"))),
        Some(Short::Memory {
            free: 3 * GIB,
            total: 8 * GIB,
            needs: 4 * GIB,
            point: 2 * GIB,
        }),
        "the layer is not here: 2 + 2 of the 3 free"
    );
    let Ok(_) = state.put::<Layers>(proto::StoredLayer {
        layer: Some(memory("lyr-q")),
        whole: true,
        here: vec![String::from(W)],
    });
    assert!(
        takes(&state, 2 * GIB, Under::Point(String::from("pnt-q"))),
        "the layer is here, in the memory in use already: 2 of the 3 free, and 4 of 8 given"
    );
}

#[test]
fn a_running_machine_s_regions_name_what_is_under_it_and_their_top_is_its_own() {
    let mut state = at(13);
    worker(&mut state, 8 * GIB, 0, false);
    places(&mut state, &[("lyr-p", 2 * GIB), ("lyr-top", 4 * GIB)]);
    machine(&mut state, "mch-1", 2 * GIB, None);
    state.put_regions([proto::MachineRegion {
        machine: String::from("mch-1"),
        at: 0,
        size: 2 * GIB,
        layers: vec![String::from("lyr-p"), String::from("lyr-top")],
    }]);
    assert_eq!(
        short(&state, 5 * GIB, Under::Nothing),
        Some(Short::MayGive {
            given: 4 * GIB,
            total: 8 * GIB,
            times: 1.0,
            needs: 5 * GIB,
            point: 0,
            under: 2 * GIB,
        }),
        "its own 2 and the 2 under it; its top is its own memory"
    );
}

#[test]
fn a_layer_the_pool_holds_no_place_for_counts_nothing() {
    let mut state = at(13);
    worker(&mut state, 8 * GIB, 0, false);
    point(&mut state, "pnt-unready", &["lyr-unready"]);
    assert!(
        takes(&state, 8 * GIB, Under::Point(String::from("pnt-unready"))),
        "placed as below the thirteenth: the worker's own check is the guard"
    );
}

#[test]
fn a_growth_the_twelfth_rules_allowed_is_refused_once_the_point_under_it_counts() {
    let twelfth = bench(12, false);
    assert!(place::grows(&twelfth, W, 1, 5 * GIB).is_ok(), "2 + 5 of 8");
    let thirteenth = bench(13, false);
    assert!(
        place::grows(&thirteenth, W, 1, 5 * GIB).is_err(),
        "2 + 2 under it + 5 of 8"
    );
    assert_eq!(
        short(&thirteenth, 5 * GIB, Under::Nothing),
        Some(Short::MayGive {
            given: 4 * GIB,
            total: 8 * GIB,
            times: 1.0,
            needs: 5 * GIB,
            point: 0,
            under: 2 * GIB,
        }),
        "its words say what the point under it takes of what was given"
    );
}

/// A machine waiting for room, carried on from `from`: on no worker, wanted
/// running.
fn waiting(state: &mut State, id: &str, memory: u64, from: &str) {
    let mut placed = proto::Placed {
        id: String::from(id),
        shape: Some(model::Shape {
            cpus: 1,
            memory,
            ..Default::default()
        }),
        from: Some(String::from(from)),
        ..Default::default()
    };
    placed.set_wanted(Phase::Running);
    placed.set_phase(Phase::Stopped);
    let Ok(_) = state.put::<Machines>(placed);
}

/// The pass that places waiting machines reckons once what each pick reads,
/// and reckons it again once it has placed one: the next pick in the same
/// pass counts the memory under the machine it placed.
#[test]
fn a_pass_that_places_a_machine_counts_what_is_under_it_for_the_next_pick() {
    let mut state = at(13);
    worker(&mut state, 8 * GIB, 0, false);
    places(&mut state, &[("lyr-a", 3 * GIB), ("lyr-b", 3 * GIB)]);
    point(&mut state, "pnt-a", &["lyr-a"]);
    point(&mut state, "pnt-b", &["lyr-b"]);
    waiting(&mut state, "mch-a", 2 * GIB, "pnt-a");
    waiting(&mut state, "mch-b", 2 * GIB, "pnt-b");
    let applied = apply_to(
        &mut state,
        proto::Change {
            change: Some(proto::change::Change::Include(proto::IncludeNode {
                node: String::from(W),
            })),
        },
    );
    assert!(matches!(applied, Outcome::Done(_)), "{applied:?}");
    let on = |id: &str| {
        state
            .table::<Machines>()
            .get(&String::from(id))
            .and_then(|machine| machine.on.clone())
    };
    assert_eq!(on("mch-a"), Some(String::from(W)), "2 + 3 of 8");
    assert_eq!(
        on("mch-b"),
        None,
        "2 + 3 given, and 2 + 3 more: 10 of 8; one that counted nothing under mch-a would take it"
    );
}

/// What the worker was given of layers under its machines.
fn under_given(state: &State, worker: &str) -> u64 {
    place::reckon(state, worker, 0, &Under::Nothing)
        .expect("a worker")
        .under_given
}

/// A machine stopped, hibernated, removed or moved away gives back what was
/// under it: the worker is given the layer no longer.
#[test]
fn a_machine_stopped_hibernated_removed_or_moved_away_gives_back_what_was_under_it() {
    let change_of = |state: &mut State, what: &str| match what {
        "stopped" => {
            let _ = state.update::<Machines, _>(&String::from("mch-1"), |machine| {
                machine.set_wanted(Phase::Stopped);
                machine.set_phase(Phase::Stopped);
            });
        }
        "hibernated" => {
            let _ = state.update::<Machines, _>(&String::from("mch-1"), |machine| {
                machine.set_wanted(Phase::Hibernated);
                machine.set_phase(Phase::Hibernated);
            });
        }
        "removed" => {
            let _ = state.delete::<Machines>(&String::from("mch-1"));
        }
        _ => {
            let _ = state.update::<Machines, _>(&String::from("mch-1"), |machine| {
                machine.on = Some(String::from("w2"));
            });
        }
    };
    for what in ["stopped", "hibernated", "removed", "moved away"] {
        let mut state = bench(13, false);
        assert_eq!(under_given(&state, W), 2 * GIB, "{what}: before");
        change_of(&mut state, what);
        assert_eq!(under_given(&state, W), 0, "{what}: given back");
    }
}

/// A machine on its way counts on both workers: the one it is on, until it
/// has left, and the one it moves to.
#[test]
fn a_machine_moving_counts_what_is_under_it_on_both_workers() {
    let mut state = bench(13, false);
    let _ = state.update::<Machines, _>(&String::from("mch-1"), |machine| {
        machine.moving = Some(String::from("w2"));
    });
    assert_eq!(under_given(&state, W), 2 * GIB, "the worker it leaves");
    assert_eq!(
        place::reckon(&state, "w2", 0, &Under::Nothing),
        None,
        "w2 is no worker here"
    );
    // The worker it moves to, as a member.
    let joined = apply_to(
        &mut state,
        proto::Change {
            change: Some(proto::change::Change::Join(proto::JoinNode {
                name: String::from("w2"),
                at: String::from("10.0.0.10"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    assert!(matches!(joined, Outcome::Done(_)), "{joined:?}");
    assert_eq!(under_given(&state, "w2"), 2 * GIB, "the worker it moves to");
}

/// A worker already past what the thirteenth rules count keeps every
/// machine it has through a change: nothing placed is moved or stopped.
#[test]
fn a_worker_past_the_count_keeps_every_machine_it_has() {
    let mut state = bench(13, false);
    machine(&mut state, "mch-2", 5 * GIB, Some("pnt-q"));
    let given = place::reckon(&state, W, 0, &Under::Nothing).expect("a worker");
    assert!(
        given.given > 8 * GIB,
        "2 + 2 under it, 5 + 3 under the other: past the 8 it may give: {given:?}"
    );
    let applied = apply_to(
        &mut state,
        proto::Change {
            change: Some(proto::change::Change::Include(proto::IncludeNode {
                node: String::from(W),
            })),
        },
    );
    assert!(matches!(applied, Outcome::Done(_)), "{applied:?}");
    for id in ["mch-1", "mch-2"] {
        let placed = state
            .table::<Machines>()
            .get(&String::from(id))
            .cloned()
            .expect("there");
        assert_eq!(
            (
                placed.on.as_deref(),
                placed.wanted(),
                placed.moving.as_deref()
            ),
            (Some(W), Phase::Running, None),
            "{id} stays where it is"
        );
    }
}

/// A point captured of a hibernated machine names its memory through the
/// hidden point it carries: from the fifteenth rules placement counts those
/// layers under a machine made from it, as under one made from the hidden
/// point itself; at the fourteenth it counts them as before.
#[test]
fn from_the_fifteenth_rules_a_point_that_carries_a_hibernation_counts_its_memory() {
    for (rules, counted) in [(14, false), (15, true)] {
        // Every build applies 14 until the last piece of rules 15 raises
        // what builds say: the state takes the rules once it is set up.
        let mut state = at(14);
        worker(&mut state, 4 * GIB, 0, false);
        state.set_rules(rules);
        places(&mut state, &[("m-hid", 3 * GIB)]);
        point(&mut state, "m0.h1", &["m-hid"]);
        let Ok(_) = state.put::<crate::state::Carried>(crate::state::maps::CarriedPoint::new(
            String::from("pnt-carried"),
            String::from("m0.h1"),
        ));
        assert!(
            !takes(&state, 2 * GIB, Under::Point(String::from("m0.h1"))),
            "at rules {rules}: the hidden point's own layers count"
        );
        assert_eq!(
            !takes(&state, 2 * GIB, Under::Point(String::from("pnt-carried"))),
            counted,
            "at rules {rules}: the carried layers count only from the fifteenth"
        );
        assert_eq!(
            short(&state, 2 * GIB, Under::Point(String::from("pnt-carried"))).is_some(),
            counted,
            "at rules {rules}: NoRoom says what the carried layers need only from the fifteenth"
        );
    }
}
