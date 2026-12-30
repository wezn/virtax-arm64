//! From the thirteenth rules a worker's word that a machine's run ended
//! before the worker saw it end, said while the cluster has it running,
//! fails every point of the machine not yet taken, and changes neither its
//! phase nor its wanted phase: the machine is started again. Below them the
//! word changes nothing.

use super::*;

/// A cluster at `rules`, its worker w1 applying every rules this build does.
fn at(rules: u32) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from("n1"),
            ..Default::default()
        })),
    ));
    state
}

fn captured(state: &mut State, point: &str) {
    done::<model::Point>(apply(
        state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from(point),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-boot"),
                live: format!("{point}-boot-live"),
            }],
        })),
    ));
}

fn run_ended(state: &mut State) {
    done::<proto::Placed>(report(
        state,
        Reported::Stayed(proto::reported::Stayed {
            machine: String::from("m1"),
            why: String::from("the machine's process was gone when its worker came to it"),
            doing: proto::Doing::Run.into(),
            point: String::new(),
            at: None,
        }),
    ));
}

fn point(state: &State, id: &str) -> model::Point {
    state
        .table::<Points>()
        .get(&String::from(id))
        .cloned()
        .expect("the point is there")
}

#[test]
fn from_the_thirteenth_rules_a_run_ended_unseen_fails_its_points_and_the_machine_runs_on() {
    for (rules, failed) in [
        (12, None),
        (
            13,
            Some("its machine's run ended before the point was taken"),
        ),
    ] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        captured(&mut state, "p1");
        run_ended(&mut state);
        let p1 = point(&state, "p1");
        assert_eq!(p1.failed.as_deref(), failed, "at rules {rules}");
        assert!(!p1.ready, "at rules {rules}");
        let m1 = machine_of(&state, "m1").expect("the machine").clone();
        assert_eq!(
            (m1.phase(), m1.wanted()),
            (Phase::Running, Phase::Running),
            "at rules {rules}: the machine runs on"
        );
        assert_eq!(
            m1.called_off, None,
            "at rules {rules}: nothing was called off"
        );
        transition(&mut state, "m1", Phase::Running);
        captured(&mut state, "p2");
        assert_eq!(
            point(&state, "p2").failed,
            None,
            "at rules {rules}: a later point stands"
        );
    }
}

/// The worker's word, its run ended unseen, naming one point of `machine`.
fn run_ended_naming(state: &mut State, machine: &str, point: &str) {
    done::<proto::Placed>(report(
        state,
        Reported::Stayed(proto::reported::Stayed {
            machine: String::from(machine),
            why: String::from("the machine's process was gone when its worker came to it"),
            doing: proto::Doing::Run.into(),
            point: String::from(point),
            at: None,
        }),
    ));
}

/// From the thirteenth rules a Run word that names a point fails that point
/// alone, while it is the machine's and open; below them, or for a point of
/// another machine, one already failed, or one taken, it changes nothing.
#[test]
fn from_the_thirteenth_rules_a_run_ended_naming_a_point_fails_that_point_alone() {
    for (rules, failed) in [
        (12, None),
        (
            13,
            Some(
                "its worker never takes it: it was asked of its machine's run that ended, or agreed before the worker had seen the run that followed",
            ),
        ),
    ] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        disk(&mut state, "d2");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        done::<proto::Placed>(apply(&mut state, efi_machine("m2", "d2", "10.1.0.3")));
        transition(&mut state, "m1", Phase::Running);
        transition(&mut state, "m2", Phase::Running);
        captured(&mut state, "p1");
        captured(&mut state, "p2");
        run_ended_naming(&mut state, "m2", "p1");
        assert_eq!(
            point(&state, "p1").failed,
            None,
            "at rules {rules}: of another machine"
        );
        run_ended_naming(&mut state, "m1", "p1");
        assert_eq!(
            point(&state, "p1").failed.as_deref(),
            failed,
            "at rules {rules}"
        );
        assert_eq!(
            point(&state, "p2").failed,
            None,
            "at rules {rules}: only the point named"
        );
        let m1 = machine_of(&state, "m1").expect("the machine").clone();
        assert_eq!((m1.phase(), m1.wanted()), (Phase::Running, Phase::Running));
        assert_eq!(m1.called_off, None);
    }
    let mut state = at(13);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    captured(&mut state, "p1");
    run_ended_naming(&mut state, "m1", "p1");
    let failed = point(&state, "p1").failed;
    run_ended_naming(&mut state, "m1", "p1");
    assert_eq!(
        point(&state, "p1").failed,
        failed,
        "a point failed already keeps its why"
    );
    captured(&mut state, "p3");
    let Ok(_) = state.put::<Taken>(proto::PointTaken {
        point: String::from("p3"),
        taken: Some(proto::Taken::default()),
        kept: false,
        machine: String::new(),
    });
    run_ended_naming(&mut state, "m1", "p3");
    assert_eq!(point(&state, "p3").failed, None, "a point taken is left");
}
