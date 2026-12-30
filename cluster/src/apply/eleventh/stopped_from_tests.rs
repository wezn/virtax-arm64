//! At the raise to the eleventh rules, a machine left stopped with a `from`
//! that names no point keeps none; any other machine is as it was.

use super::super::held;
use super::super::{Phase, Points, Taken, model, proto};
use super::*;

fn placed(id: &str, phase: Phase, from: &str) -> proto::Placed {
    proto::Placed {
        id: String::from(id),
        phase: phase as i32,
        wanted: phase as i32,
        from: Some(String::from(from)),
        ..Default::default()
    }
}

#[test]
fn a_machine_stopped_with_a_from_that_names_no_point_keeps_none_at_the_raise() {
    let mut state = held::with(
        proto::State {
            rules: 10,
            ..Default::default()
        },
        vec![
            placed("mch_cut", Phase::Stopped, "mch_cut.h1"),
            placed("mch_made", Phase::Stopped, "pnt_kept"),
            placed("mch_runs", Phase::Running, "mch_runs.h1"),
            placed("mch_carried", Phase::Stopped, "m1.hibernate.1"),
        ],
    );
    let Ok(_) = state.put::<Taken>(proto::PointTaken {
        point: String::from("m1.hibernate.1"),
        kept: true,
        machine: String::from("m1"),
        ..Default::default()
    });
    let Ok(_) = state.put::<Points>(model::Point {
        id: String::from("pnt_kept"),
        ..Default::default()
    });
    at_the_raise(
        &mut state,
        &crate::proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: Vec::new(),
        },
    );
    let from: std::collections::BTreeMap<String, Option<String>> = held::machines(&state)
        .into_iter()
        .map(|machine| (machine.id, machine.from))
        .collect();
    let some = |from: &str| Some(String::from(from));
    assert_eq!(
        from,
        std::collections::BTreeMap::from([
            (String::from("mch_carried"), some("m1.hibernate.1")),
            (String::from("mch_cut"), None),
            (String::from("mch_made"), some("pnt_kept")),
            (String::from("mch_runs"), some("mch_runs.h1")),
        ])
    );
}
