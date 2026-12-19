use super::*;
use prost::Message;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn report(state: &mut State, reported: Reported) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    )
}

fn transition(state: &mut State, on: &str, to: Phase) {
    done::<proto::Placed>(report(
        state,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: to as i32,
            on: String::from(on),
        }),
    ));
}

fn join(state: &mut State, name: &str, at: &str) {
    done::<proto::Member>(apply(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from(at),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
}

fn moving() -> State {
    let mut state = State::default();
    join(&mut state, "w1", "10.0.0.1");
    join(&mut state, "w2", "10.0.0.2");
    done::<model::Disk>(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("d1-live"),
            base: String::from("d1-base"),
        })),
    ));
    done::<model::Disk>(report(
        &mut state,
        Reported::Ready(proto::ReadyDisk {
            disk: String::from("d1"),
            size: 0,
            says: None,
        }),
    ));
    done::<proto::Placed>(apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        })),
    ));
    transition(&mut state, "w1", Phase::Running);
    done::<proto::Placed>(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        })),
    ));
    state
}

fn moved() -> State {
    let mut state = moving();
    done::<proto::Noted>(report(
        &mut state,
        Reported::Taken(proto::TakenHere {
            point: String::from("m1.move.1"),
            of: Some(proto::Taken::default()),
            machine: String::from("m1"),
        }),
    ));
    done::<proto::Placed>(report(
        &mut state,
        Reported::Moved(proto::reported::Moved {
            machine: String::from("m1"),
            to: String::from("w2"),
            from: String::from("m1.move.1"),
        }),
    ));
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.on.as_deref(), Some("w2"));
    assert_eq!(machine.moving.as_deref(), Some("w2"));
    assert_eq!(machine.phase(), Phase::Stopped);
    state
}

#[test]
fn a_machine_reported_running_where_it_moved_has_arrived() {
    let mut state = moved();
    transition(&mut state, "w2", Phase::Running);
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.on.as_deref(), Some("w2"));
    assert_eq!(machine.moving, None);
    assert_eq!(machine.phase(), Phase::Running);
    assert_eq!(machine.from, None);
}

#[test]
fn stopping_a_machine_whose_move_did_not_end_leaves_it_moving_nowhere() {
    let mut state = moved();
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            ..Default::default()
        })),
    ));
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.moving, None);
    assert_eq!(machine.on, None);
    assert_eq!(place::given_to(&state, "w2"), 0);
    assert_eq!(place::given_to(&state, "w1"), 0);
}

#[test]
fn stopping_a_machine_on_its_way_to_another_worker_stops_its_memory_counting_there() {
    let mut state = moving();
    assert_eq!(place::given_to(&state, "w2"), 1 << 30);
    done::<proto::Wanted>(apply(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            ..Default::default()
        })),
    ));
    transition(&mut state, "w1", Phase::Stopped);
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.moving, None);
    assert_eq!(place::given_to(&state, "w2"), 0);
}

#[test]
fn a_machine_reported_stopped_where_it_moved_is_no_longer_moving() {
    let mut state = moved();
    transition(&mut state, "w2", Phase::Stopped);
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.moving, None);
    assert_eq!(machine.phase(), Phase::Stopped);
    assert_eq!(place::given_to(&state, "w2"), 0);
}

#[test]
fn a_machine_reported_stopped_before_its_switch_is_no_longer_moving() {
    let mut state = moving();
    transition(&mut state, "w1", Phase::Stopped);
    let machine = &held::machine(&state, 0);
    assert_eq!(machine.moving, None);
    assert_eq!(place::given_to(&state, "w2"), 0);
}
