//! A disk let go without being made whole, as copy and capture are refused
//! for it, and the disks they are not refused for.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn held(by: &str, layer: &str) -> proto::Segment {
    proto::Segment {
        on: String::from("pool-a"),
        at: 0,
        r#use: Some(proto::segment::Use::Held(proto::segment::Held {
            by: String::from(by),
            layer: Some(disk_layer(layer)),
            ..Default::default()
        })),
    }
}

fn sealed(layer: &str) -> proto::Segment {
    proto::Segment {
        on: String::from("pool-a"),
        at: 0,
        r#use: Some(proto::segment::Use::Sealed(proto::segment::Sealed {
            layer: Some(disk_layer(layer)),
        })),
    }
}

/// A state with disk `d`: its chain, who has it open and who holds it, and
/// the places of the pool.
fn with(
    chain: &[(&str, Is)],
    open: Option<&str>,
    holder: Option<&str>,
    segments: Vec<proto::Segment>,
) -> State {
    crate::apply::state_of(
        State::from_ordered(
            proto::State {
                ..Default::default()
            },
            segments,
        ),
        vec![proto::Volume {
            lost: None,
            captures: Vec::new(),
            name: String::from("d"),
            size: 1 << 30,
            chain: chain
                .iter()
                .map(|(layer, is)| chain_layer(layer, *is))
                .collect(),
            open: open.map(String::from),
            held: holder.map(String::from),
            left: None,
        }],
        Vec::new(),
    )
}

#[test]
fn a_disk_let_go_unfrozen_with_places_held_by_another_worker_is_not_whole() {
    let let_go = with(
        &[("l0", Is::Live)],
        None,
        None,
        vec![held("w1", "l0"), held("w1", "l0")],
    );
    assert_eq!(
        not_whole(&let_go.clone(), "d"),
        Some(model::DiskNotWhole {
            disk: String::from("d"),
            worker: None,
        }),
        "open nowhere, held nowhere, its live layer's places held by w1: any worker's start and stop makes it whole"
    );
    let held_elsewhere = with(
        &[("l0", Is::Live)],
        Some("w2"),
        Some("w2"),
        vec![held("w1", "l0")],
    );
    assert!(
        not_whole(&held_elsewhere.clone(), "d").is_some(),
        "open on w2, its places held by w1, which has it no more"
    );
}

#[test]
fn healthy_disks_are_never_refused() {
    let cases = [
        (
            "a machine running or paused: open and held where its places are",
            with(
                &[("l0", Is::Live)],
                Some("w1"),
                Some("w1"),
                vec![held("w1", "l0")],
            ),
        ),
        (
            "held by its worker, not open (stopped, not let go yet)",
            with(
                &[("l0", Is::Live)],
                None,
                Some("w1"),
                vec![held("w1", "l0")],
            ),
        ),
        (
            "mid-move: open and held where the switch put it and its places",
            with(
                &[("l0", Is::Live)],
                Some("w2"),
                Some("w2"),
                vec![held("w2", "l0")],
            ),
        ),
        (
            "stopped or hibernated normally: frozen and sealed, a live layer with nothing",
            with(
                &[("l0", Is::Frozen), ("l1", Is::Live)],
                None,
                None,
                vec![sealed("l0")],
            ),
        ),
        (
            "never attached: a live layer with no place",
            with(&[("l0", Is::Live)], None, None, Vec::new()),
        ),
        (
            "a frozen disk, a point's: no live layer, its layer sealed",
            with(&[("l0", Is::Frozen)], None, None, vec![sealed("l0")]),
        ),
        (
            "another layer's places held elsewhere",
            with(&[("l0", Is::Live)], None, None, vec![held("w1", "other")]),
        ),
    ];
    for (case, state) in cases {
        assert_eq!(not_whole(&state.clone(), "d"), None, "{case}");
    }
    assert_eq!(
        not_whole(&(State::default()).clone(), "d"),
        None,
        "no such disk"
    );
}

/// Whoever reports a layer whole seals every place of it, whoever held it:
/// a worker that opened a disk let go unfrozen and froze it at its stop
/// takes the old holder's places with its own.
#[test]
fn a_layer_reported_whole_seals_every_place_held_for_it_whoever_holds_it() {
    let mut state = with(
        &[("l0", Is::Live)],
        None,
        None,
        vec![held("w1", "l0"), held("w3", "l0")],
    );
    let outcome = apply(
        &mut state,
        proto::Change {
            change: Some(Change::Reported(proto::Reported {
                reported: Some(Reported::Whole(disk_layer("l0"))),
                ..Default::default()
            })),
        },
    );
    assert!(
        matches!(outcome, Outcome::Done(_)),
        "whole is taken: {outcome:?}"
    );
    assert!(
        state.segments().iter().all(|segment| matches!(
            &segment.r#use,
            Some(proto::segment::Use::Sealed(sealed)) if sealed.layer == Some(disk_layer("l0"))
        )),
        "every place sealed: {:?}",
        state.segments().iter().collect::<Vec<_>>()
    );
}

#[test]
fn a_frozen_layer_never_sealed_anywhere_in_the_chain_is_not_whole() {
    let middle = with(
        &[("l0", Is::Frozen), ("l1", Is::Frozen), ("l2", Is::Live)],
        None,
        None,
        vec![sealed("l0"), held("w1", "l1")],
    );
    assert_eq!(
        not_whole(&middle.clone(), "d"),
        Some(model::DiskNotWhole {
            disk: String::from("d"),
            worker: Some(String::from("w1")),
        }),
        "a frozen layer in the middle whose places w1 holds, which has the disk no more: only w1 can make it whole"
    );
}

#[test]
fn a_frozen_layer_being_sealed_by_the_writer_of_a_volume_sharing_it_is_not_refused() {
    let mut state = with(
        &[("l0", Is::Frozen), ("c0", Is::Live)],
        None,
        None,
        vec![held("w1", "l0")],
    );
    assert!(
        state
            .put::<crate::state::Volumes>(proto::Volume {
                lost: None,
                captures: Vec::new(),
                name: String::from("source"),
                size: 1 << 30,
                chain: vec![chain_layer("l0", Is::Frozen), chain_layer("l1", Is::Live)],
                open: Some(String::from("w1")),
                held: Some(String::from("w1")),
                left: None,
            })
            .is_ok_and(|before| before.is_none())
    );
    assert_eq!(
        not_whole(&state.clone(), "d"),
        None,
        "w1 froze l0 for the source it has open and is sealing it"
    );
}

fn arriving_machine(disk: &str, from: &str) -> proto::Placed {
    proto::Placed {
        id: String::from("m"),
        shape: Some(model::Shape {
            devices: vec![model::Device {
                kind: Some(model::device::Kind::Block(model::BlockDevice {
                    name: String::from("root"),
                    disk: String::from(disk),
                    ..Default::default()
                })),
            }],
            ..Default::default()
        }),
        arriving: Some(proto::Arriving {
            from: String::from(from),
        }),
        ..Default::default()
    }
}

#[test]
fn a_disk_whose_machine_is_arriving_or_whose_let_go_is_under_way_is_not_let_go() {
    let mut arriving = with(
        &[("l0", Is::Live)],
        Some("w2"),
        Some("w2"),
        vec![held("w2", "l0")],
    );
    held::put(&mut arriving, arriving_machine("d", "w1"));
    assert_eq!(
        not_let_go(&arriving.clone(), "d"),
        Some(model::DiskNotLetGo {
            disk: String::from("d"),
            worker: String::from("w1"),
        }),
        "its machine is on its way from w1"
    );
    let letting_go = with(
        &[("l0", Is::Live)],
        None,
        Some("w1"),
        vec![held("w1", "l0")],
    );
    assert_eq!(
        not_let_go(&letting_go.clone(), "d"),
        Some(model::DiskNotLetGo {
            disk: String::from("d"),
            worker: String::from("w1"),
        }),
        "held, open no more, its live layer not whole yet"
    );
    let cases = [
        (
            "running: open where it is held",
            with(
                &[("l0", Is::Live)],
                Some("w1"),
                Some("w1"),
                vec![held("w1", "l0")],
            ),
        ),
        (
            "let go whole: sealed, held nowhere",
            with(
                &[("l0", Is::Frozen), ("l1", Is::Live)],
                None,
                None,
                vec![sealed("l0")],
            ),
        ),
        (
            "held with an empty live layer (let_go's own case)",
            with(&[("l0", Is::Live)], None, Some("w1"), Vec::new()),
        ),
        (
            "never attached",
            with(&[("l0", Is::Live)], None, None, Vec::new()),
        ),
    ];
    for (case, state) in cases {
        assert_eq!(not_let_go(&state.clone(), "d"), None, "{case}");
    }
}

/// A machine arriving on w1 and stopped there: the stop ends `arriving` at
/// once, and its disk stays open on w1 until w1 has let it go and says the
/// machine stopped. Until then a copy waits; a normal stop's copy goes
/// through the moment it is done.
#[test]
fn a_disk_whose_machine_is_being_stopped_or_hibernated_is_not_let_go_yet() {
    let stopping = |phase: Phase, wanted: Phase, open: Option<&str>| {
        let mut state = with(
            &[("l0", Is::Live)],
            open,
            open,
            open.map(|on| vec![held(on, "l0")]).unwrap_or_default(),
        );
        let mut machine = arriving_machine("d", "w0");
        machine.on = Some(String::from("w1"));
        machine.set_wanted(wanted);
        machine.set_phase(phase);
        machine.arriving = None;
        held::put(&mut state, machine);
        state
    };
    let refused = Some(model::DiskNotLetGo {
        disk: String::from("d"),
        worker: String::from("w1"),
    });
    assert_eq!(
        not_let_go(
            &(stopping(Phase::Running, Phase::Stopped, Some("w1"))).clone(),
            "d"
        ),
        refused,
        "wanted stopped, still running, its disk open on w1"
    );
    assert_eq!(
        not_let_go(
            &(stopping(Phase::Running, Phase::Hibernated, Some("w1"))).clone(),
            "d"
        ),
        refused,
        "wanted hibernated, not hibernated yet"
    );
    assert_eq!(
        not_let_go(
            &(stopping(Phase::Stopped, Phase::Stopped, Some("w1"))).clone(),
            "d"
        ),
        refused,
        "said stopped while its disk is still open on w1"
    );
    assert_eq!(
        not_let_go(
            &(stopping(Phase::Stopped, Phase::Stopped, None)).clone(),
            "d"
        ),
        None,
        "stopped and let go: the copy goes through"
    );
    assert_eq!(
        not_let_go(
            &(stopping(Phase::Running, Phase::Running, Some("w1"))).clone(),
            "d"
        ),
        None,
        "running: copied as the machine's worker marks it"
    );
    assert_eq!(
        not_let_go(
            &(stopping(Phase::Hibernated, Phase::Hibernated, None)).clone(),
            "d"
        ),
        None,
        "hibernated and let go"
    );
}
