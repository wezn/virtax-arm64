//! A node's own report that a layer is whole or a point's state kept, naming
//! its places, still on its way: each of the node's merged views is the
//! state the agreed change will leave, but for the node's count of reports,
//! which moves only with the agreed one.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use std::sync::Arc;

use virtax_machine::proto as model;

use super::*;
use crate::proto::{self, segment::Use};
use crate::raft::Shared;

fn disk_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(name))),
    }
}

fn state_of(point: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::State(String::from(point))),
    }
}

fn held(at: u64, layer: proto::StoredLayerName) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: Some(Use::Held(proto::segment::Held {
            by: String::from("w1"),
            layer: Some(layer),
            incarnation: 5,
            sequence: 3,
        })),
    }
}

fn chain(layers: &[(&str, proto::chain_layer::Is)]) -> Vec<proto::ChainLayer> {
    layers
        .iter()
        .map(|(layer, is)| proto::ChainLayer {
            layer: String::from(*layer),
            is: *is as i32,
        })
        .collect()
}

/// As a real worker's cluster has it: w1 has reported up to its sequence 9.
/// Disk d1, open on w1 for machine m1, has its frozen layer l0 at places 1
/// (written) and 2 (granted, never written); disk c1, copied from d1, waits
/// for l0 to be whole. Point p1 of m1 is taken and not kept yet; its state
/// is at places 3 (written) and 4 (granted, never written).
fn agreed() -> State {
    use proto::chain_layer::Is;
    let mut machine = proto::Placed {
        id: String::from("m1"),
        on: Some(String::from("w1")),
        ..Default::default()
    };
    machine.set_phase(model::Phase::Running);
    machine.set_wanted(model::Phase::Running);
    let mut state = crate::apply::state_of(
        crate::apply::held::with(
            proto::State {
                rules: 5,
                ..Default::default()
            },
            vec![machine],
        )
        .with_places(vec![
            held(1, disk_layer("l0")),
            held(2, disk_layer("l0")),
            held(3, state_of("p1")),
            held(4, state_of("p1")),
        ]),
        vec![
            proto::Volume {
                lost: None,
                captures: Vec::new(),
                name: String::from("d1"),
                size: 1 << 30,
                chain: chain(&[("l0", Is::Frozen), ("l1", Is::Live)]),
                open: Some(String::from("w1")),
                held: Some(String::from("w1")),
                left: None,
            },
            proto::Volume {
                lost: None,
                captures: Vec::new(),
                name: String::from("c1"),
                size: 1 << 30,
                chain: chain(&[("l0", Is::Frozen), ("c1-live", Is::Live)]),
                open: None,
                held: None,
                left: None,
            },
        ],
        vec![proto::StoredLayer {
            layer: Some(disk_layer("l0")),
            ..Default::default()
        }],
    );
    for id in ["d1", "c1"] {
        let Ok(_) = state.put::<crate::state::Disks>(model::Disk {
            id: String::from(id),
            size: 1 << 30,
            ready: id == "d1",
            ..Default::default()
        });
    }
    let Ok(_) = state.put::<crate::state::ReportedUpTo>(proto::ReportsUpTo {
        node: String::from("w1"),
        incarnation: 5,
        sequence: 9,
    });
    let point = model::Point {
        id: String::from("p1"),
        of: String::from("m1"),
        ..Default::default()
    };
    let taken = proto::PointTaken {
        point: String::from("p1"),
        taken: Some(proto::Taken::default()),
        kept: false,
        machine: String::from("m1"),
    };
    crate::state::points::holding_in(state, [point], [taken])
}

/// The report naming the written place `at`: as w1 registers it, with no
/// reporter and no count, or as it is agreed, stamped with w1's next
/// sequence.
fn report(reported: proto::reported::Reported, at: u64, stamped: bool) -> Change {
    Change {
        change: Some(proto::change::Change::Reported(proto::Reported {
            reported: Some(reported),
            by: String::from(if stamped { "w1" } else { "" }),
            incarnation: if stamped { 5 } else { 0 },
            sequence: if stamped { 10 } else { 0 },
            made_of: Some(proto::Places {
                places: vec![proto::SegmentAt {
                    on: String::from("pool"),
                    at,
                }],
            }),
        })),
    }
}

#[test]
fn a_pending_whole_or_kept_naming_its_places_is_in_both_views_as_the_agreed_change_leaves_the_state()
 {
    use proto::reported::Reported;
    let cases = [
        (
            "a whole of a disk layer",
            Reported::Whole(disk_layer("l0")),
            1,
        ),
        (
            "a kept point's state",
            Reported::Kept(String::from("p1")),
            3,
        ),
        (
            "a whole of a point's state",
            Reported::Whole(state_of("p1")),
            3,
        ),
    ];
    for (case, reported, at) in cases {
        let mut expected = agreed();
        let applied = apply::apply_to(&mut expected, report(reported.clone(), at, true));
        assert!(
            matches!(applied, apply::Outcome::Done(_)),
            "{case}: {applied:?}"
        );
        crate::state::images::reported_as(&mut expected, &agreed());
        assert!(
            expected != agreed(),
            "{case}: the agreed change changes the state"
        );
        let repository = Repository::new(Some(Arc::new(Shared::holding(agreed()))), "w1");
        repository.register(report(reported, at, false));
        for (view, state) in [
            ("merged", repository.merged()),
            ("light", repository.merged_light()),
        ] {
            assert!(
                *state == expected,
                "{case}, the {view} view: {:?}\nexpected: {:?}",
                *state,
                expected
            );
        }
    }
}

/// Counts every event logged on the thread it is the default of.
struct Counting(std::sync::atomic::AtomicUsize);

impl tracing::Subscriber for Counting {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// A pending report whose places do not fit the record makes the agreed
/// apply say so loudly; the node's views, made again and again while it is
/// pending, say nothing of it.
#[test]
fn the_views_log_nothing_of_a_pending_report_the_agreed_apply_says_something_of() {
    let counting = Arc::new(Counting(std::sync::atomic::AtomicUsize::new(0)));
    let misfit = report(proto::reported::Reported::Whole(disk_layer("l0")), 9, true);
    tracing::subscriber::with_default(Arc::clone(&counting), || {
        apply::apply_to(&mut agreed(), misfit);
    });
    let agreed_says = counting.0.swap(0, std::sync::atomic::Ordering::SeqCst);
    assert!(
        agreed_says > 0,
        "the agreed apply says the named place is free"
    );
    let repository = Repository::new(Some(Arc::new(Shared::holding(agreed()))), "w1");
    repository.register(report(
        proto::reported::Reported::Whole(disk_layer("l0")),
        9,
        false,
    ));
    tracing::subscriber::with_default(Arc::clone(&counting), || {
        repository.merged();
        repository.merged_light();
    });
    assert_eq!(counting.0.load(std::sync::atomic::Ordering::SeqCst), 0);
}
