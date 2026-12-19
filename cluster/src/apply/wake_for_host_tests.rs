use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done(outcome: Outcome) -> Answer {
    match outcome {
        Outcome::Done(answer) => answer,
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => refusal.detail_type,
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

/// Two workers alive, and machine m1 with a net, running on w1.
fn cluster() -> State {
    let mut state = State::default();
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        done(apply(
            &mut state,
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
        done(apply(
            &mut state,
            change(Change::Health(proto::FoundHealth {
                node: String::from(name),
                found: proto::Found::Alive as i32,
            })),
        ));
    }
    done(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from("n1"),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            size: 1 << 30,
            live: String::from("d1-live"),
            base: String::from("d1-base"),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d1"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 28,
                        most: None,
                    }),
                })),
            }),
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    pick_from: String::from("10.1.0.0/16"),
                    ..Default::default()
                })),
            }],
            on: String::from("w1"),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from("w1"),
            })),
            ..Default::default()
        })),
    ));
    state
}

fn host(state: &mut State, id: &str, machine: &str, wakes: Option<bool>) -> proto::Host {
    let mut create = proto::CreateHost {
        id: String::from(id),
        hostname: format!("{id}.example.com"),
        to: Some(proto::HostTarget {
            machine: String::from(machine),
            port: 80,
        }),
        wakes,
        ..Default::default()
    };
    create.set_mode(proto::Mode::Pass);
    done(apply(state, change(Change::CreateHost(create))))
        .decode()
        .unwrap()
}

/// m1 hibernated: its phase and what is wanted of it, and no worker.
fn hibernated(mut state: State) -> State {
    held::change(&mut state, 0, |machine| {
        machine.set_phase(Phase::Hibernated);
        machine.set_wanted(Phase::Hibernated);
        machine.on = None;
    });
    state
}

fn wake_for(host: &str, machine: &str) -> proto::Change {
    change(Change::WakeForHost(proto::WakeForHost {
        host: String::from(host),
        machine: String::from(machine),
    }))
}

#[test]
fn a_host_keeps_whether_it_wakes_its_machine() {
    let mut state = cluster();
    assert!(host(&mut state, "h-wakes", "m1", Some(true)).wakes);
    assert!(
        !host(&mut state, "h-sleeps", "m1", None).wakes,
        "off unless said"
    );
}

#[test]
fn a_host_that_wakes_its_hibernated_machine_wakes_it_as_machine_wake_would() {
    let mut state = cluster();
    host(&mut state, "h-wakes", "m1", Some(true));
    let start = hibernated(state);
    let mut by_host = start.clone();
    let woken = apply(&mut by_host, wake_for("h-wakes", "m1"));
    let mut by_caller = start.clone();
    let asked = apply(
        &mut by_caller,
        change(Change::WakeMachine(proto::WakeMachine {
            machine: String::from("m1"),
            on: String::new(),
        })),
    );
    assert_eq!(woken, asked);
    assert!(by_host == by_caller, "the same state as a caller's wake");
    assert_eq!(held::machine(&by_host, 0).wanted(), Phase::Running);
}

#[test]
fn a_node_can_wake_nothing_a_host_that_wakes_does_not_point_at() {
    let mut state = cluster();
    host(&mut state, "h-wakes", "m1", Some(true));
    host(&mut state, "h-sleeps", "m1", None);
    host(&mut state, "h-other", "m1", Some(true));
    if let Some(mut other) = state
        .table::<crate::state::Hosts>()
        .get(&String::from("h-other"))
        .cloned()
        && let Some(to) = other.to.as_mut()
    {
        to.machine = String::from("m-other");
        state.put::<crate::state::Hosts>(other).unwrap();
    }
    let asleep = hibernated(state.clone());
    let mut waking = asleep.clone();
    held::change(&mut waking, 0, |machine| machine.set_wanted(Phase::Running));
    for (case, start, asked, why) in [
        (
            "a host that does not wake",
            asleep.clone(),
            wake_for("h-sleeps", "m1"),
            "virtax.cluster.HostDoesNotWake",
        ),
        (
            "a host for another machine",
            asleep.clone(),
            wake_for("h-other", "m1"),
            "virtax.cluster.HostDoesNotWake",
        ),
        (
            "no such host",
            asleep.clone(),
            wake_for("h-none", "m1"),
            "virtax.cluster.NoSuchHost",
        ),
        (
            "a running machine",
            state.clone(),
            wake_for("h-wakes", "m1"),
            "virtax.cluster.NotHibernated",
        ),
        (
            "a machine waking already",
            waking,
            wake_for("h-wakes", "m1"),
            "virtax.cluster.NotHibernated",
        ),
    ] {
        let mut after = start.clone();
        assert_eq!(refused(apply(&mut after, asked)), why, "{case}");
        assert!(after == start, "{case}: a refused wake changes nothing");
    }
}

#[test]
fn a_move_carries_the_longest_it_may_hold_the_machine_still() {
    let mut state = cluster();
    let placed: proto::Placed = done(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: Some(250),
            draining: String::new(),
        })),
    ))
    .decode()
    .unwrap();
    assert_eq!(
        (placed.moving.as_deref(), placed.held_still_at_most),
        (Some("w2"), Some(250))
    );
}
