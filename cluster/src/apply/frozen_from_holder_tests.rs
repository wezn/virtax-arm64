use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done(outcome: Outcome) {
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

fn frozen(by: &str, incarnation: u64, sequence: u64, volume: &str, live: &str) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(Reported::Frozen(proto::reported::Frozen {
            frozen: String::from(volume),
            live: String::from(live),
        })),
        by: String::from(by),
        incarnation,
        sequence,
        made_of: None,
    }))
}

fn chain(state: &State, volume: &str) -> Vec<(String, bool)> {
    crate::apply::volume(state, volume)
        .unwrap()
        .chain
        .iter()
        .map(|layer| (layer.layer.clone(), layer.is() == Is::Live))
        .collect()
}

/// Workers w0 and w1, machine m1 running on w0 with its disk d1 open there,
/// and disk d2 that no worker has.
fn cluster() -> State {
    let mut state = State::default();
    for (name, at) in [("w0", "10.0.0.1"), ("w1", "10.0.0.2")] {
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
    for disk in ["d1", "d2"] {
        done(apply(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from(disk),
                size: 1 << 30,
                live: format!("{disk}-1"),
                base: format!("{disk}-base"),
                ..Default::default()
            })),
        ));
        done(apply(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Ready(proto::ReadyDisk {
                    disk: String::from(disk),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        ));
    }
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
            on: String::from("w0"),
            ..Default::default()
        })),
    ));
    done(apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from("w0"),
            })),
            ..Default::default()
        })),
    ));
    assert_eq!(
        crate::apply::volume(&state, "d1").and_then(|volume| volume.open.as_deref()),
        Some("w0")
    );
    state
}

#[test]
fn a_freeze_told_again_by_the_other_worker_after_a_capture_changes_nothing() {
    let mut state = cluster();
    done(apply(&mut state, frozen("w0", 1, 1, "d1", "d1-2")));
    let captured = chain(&state, "d1");
    assert_eq!(captured.last(), Some(&(String::from("d1-2"), true)));
    let before = state.clone();
    let outcome = apply(&mut state, frozen("w1", 7, 1, "d1", "d1-1"));
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.NotItsVolume"),
        "{outcome:?}"
    );
    assert_eq!(chain(&state, "d1"), captured, "the record does not change");
    assert!(
        state.table::<crate::state::Volumes>() == before.table::<crate::state::Volumes>(),
        "no volume's record changes"
    );
}

#[test]
fn the_volume_s_own_worker_telling_an_old_freeze_again_changes_nothing() {
    let mut state = cluster();
    done(apply(&mut state, frozen("w0", 1, 1, "d1", "d1-2")));
    done(apply(&mut state, frozen("w0", 1, 2, "d1", "d1-3")));
    let current = chain(&state, "d1");
    for (sequence, live) in [(1, "d1-2"), (2, "d1-1"), (3, "d1-3")] {
        done(apply(&mut state, frozen("w0", 2, sequence, "d1", live)));
        assert_eq!(
            chain(&state, "d1"),
            current,
            "a live layer the volume has already: {live}"
        );
    }
}

#[test]
fn a_new_freeze_is_taken_from_the_volume_s_worker_from_the_worker_it_moves_to_and_for_a_volume_nobody_has()
 {
    let mut state = cluster();
    done(apply(&mut state, frozen("w0", 1, 1, "d1", "d1-2")));
    assert_eq!(
        chain(&state, "d1").last(),
        Some(&(String::from("d1-2"), true))
    );
    done(apply(&mut state, frozen("w1", 1, 1, "d2", "d2-2")));
    assert_eq!(
        chain(&state, "d2").last(),
        Some(&(String::from("d2-2"), true))
    );
    done(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w1"),
            ..Default::default()
        })),
    ));
    done(apply(&mut state, frozen("w1", 1, 2, "d1", "d1-3")));
    assert_eq!(
        chain(&state, "d1").last(),
        Some(&(String::from("d1-3"), true))
    );
}
