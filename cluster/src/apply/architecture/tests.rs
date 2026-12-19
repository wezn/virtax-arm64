use super::*;
use crate::apply::{Outcome, apply_to};
use crate::proto::change::Change;
use crate::state::{Disks, Machines, Members, Points};
use prost::Message;
use virtax_machine::proto::Phase;

const ARM: i32 = Architecture::Arm64 as i32;
const X86: i32 = Architecture::X8664 as i32;

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

fn refused(outcome: &Outcome) -> &Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(_) => panic!("done: {outcome:?}"),
    }
}

fn done<M: Message + Default>(outcome: &Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().expect("the answer reads"),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn has(state: &mut State, node: &str, architecture: i32) -> Outcome {
    apply_to(
        state,
        change(Change::HasSaid(proto::HasSaid {
            node: String::from(node),
            has: Some(Has {
                architecture,
                interrupt_controllers: Vec::new(),
            }),
        })),
    )
}

fn worker(state: &mut State, name: &str, architecture: i32) {
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: None,
        })),
    ));
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus: 8,
            memory_total: 16 << 30,
            ..Default::default()
        })),
    ));
    if crate::rules::eighth(state) {
        done::<proto::Noted>(&has(state, name, architecture));
    }
}

/// A disk made from an image, of `architecture` when it is said, and made
/// ready with what the image says to run.
fn image_disk(state: &mut State, id: &str, architecture: Option<i32>) -> model::Disk {
    let made: model::Disk = done(&apply_to(
        state,
        change(Change::DiskFromImage(proto::DiskFromImage {
            id: String::from(id),
            image: String::from("docker.io/library/nginx:1.29"),
            live: format!("{id}-live"),
            architecture,
            ..Default::default()
        })),
    ));
    let _ = apply_to(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Ready(proto::ReadyDisk {
                disk: String::from(id),
                size: 1 << 30,
                says: Some(model::ImageSays {
                    image: String::from("docker.io/library/nginx:1.29"),
                    command: vec![String::from("nginx")],
                    ..Default::default()
                }),
            })),
            ..Default::default()
        })),
    );
    made
}

fn empty_disk(state: &mut State, id: &str) {
    done::<model::Disk>(&apply_to(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            size: 1 << 30,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
            ..Default::default()
        })),
    ));
    let _ = apply_to(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Ready(proto::ReadyDisk {
                disk: String::from(id),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    );
}

fn size() -> Option<model::Size> {
    Some(model::Size {
        cpus: 1,
        memory: 1 << 28,
        most: None,
    })
}

fn oci(state: &mut State, id: &str, disk: &str, on: &str) -> Outcome {
    apply_to(
        state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            start: Some(model::Start {
                from: Some(model::start::From::Oci(Box::new(model::FromOci {
                    interrupt_controller: None,
                    disk: String::from(disk),
                    size: size(),
                    inside: None,
                }))),
            }),
            on: String::from(on),
            ..Default::default()
        })),
    )
}

fn efi(state: &mut State, id: &str, disk: &str, architecture: Option<i32>) -> Outcome {
    apply_to(
        state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: String::from(disk),
                    size: size(),
                    architecture,
                })),
            }),
            ..Default::default()
        })),
    )
}

fn why(outcome: &Outcome) -> (String, model::NoRoom) {
    let refusal = refused(outcome);
    assert_eq!(refusal.detail_type, "virtax.machine.NoRoom", "{refusal:?}");
    let detail: model::NoRoom = refusal.decode().expect("its detail");
    (detail.why.clone().unwrap_or_default(), detail)
}

#[test]
fn a_worker_covers_a_machine_of_its_own_architecture_alone() {
    let x86 = Has {
        architecture: X86,
        interrupt_controllers: Vec::new(),
    };
    assert!(
        covers(
            &x86,
            Needs {
                architecture: X86,
                interrupt_controller: None
            }
        )
        .is_empty()
    );
    let lacks = covers(
        &x86,
        Needs {
            architecture: ARM,
            interrupt_controller: None,
        },
    );
    assert_eq!(
        lacks,
        vec![Lacking {
            key: Some(lacking::Key::Architecture(model::ArchitectureLacking {
                has: X86,
                needs: ARM,
            })),
        }]
    );
    assert_eq!(
        not_said(),
        Architecture::X8664,
        "the default, until the owner answers"
    );
}

#[test]
fn a_machine_of_arm64_goes_only_on_a_worker_of_arm64_and_says_why_when_none_can_take_it() {
    let mut state = at(8);
    worker(&mut state, "w-x86", X86);
    worker(&mut state, "w-arm", ARM);
    let disk = image_disk(&mut state, "dsk-arm", Some(ARM));
    assert_eq!(disk.architecture, Some(ARM));
    let placed: proto::Placed = done(&oci(&mut state, "m-1", "dsk-arm", ""));
    assert_eq!(placed.on.as_deref(), Some("w-arm"));
    assert_eq!(
        placed.needs,
        Some(Needs {
            architecture: ARM,
            interrupt_controller: None
        })
    );

    image_disk(&mut state, "dsk-arm-2", Some(ARM));
    let (named, detail) = why(&oci(&mut state, "m-2", "dsk-arm-2", "w-x86"));
    assert_eq!(named, "w-x86 is x86-64 and the machine is arm64");
    assert_eq!(
        detail.lacks,
        covers(
            &Has {
                architecture: X86,
                interrupt_controllers: Vec::new()
            },
            Needs {
                architecture: ARM,
                interrupt_controller: None
            }
        )
    );

    done::<proto::Member>(&apply_to(
        &mut state,
        change(Change::Exclude(proto::ExcludeNode {
            node: String::from("w-arm"),
        })),
    ));
    let (any, _) = why(&oci(&mut state, "m-3", "dsk-arm-2", ""));
    assert_eq!(
        any,
        "no worker of arm64 can take the machine: w-arm is excluded"
    );
}

#[test]
fn a_machine_of_x86_64_in_a_cluster_of_x86_64_is_refused_in_the_words_it_was_before() {
    let mut state = at(8);
    image_disk(&mut state, "dsk-x86", None);
    let (any, _) = why(&oci(&mut state, "m-1", "dsk-x86", ""));
    assert_eq!(
        any, "",
        "no worker at all: no words, as before the eighth rules"
    );
    worker(&mut state, "w-1", X86);
    let placed: proto::Placed = done(&oci(&mut state, "m-1", "dsk-x86", ""));
    assert_eq!(
        placed.needs,
        Some(Needs {
            architecture: X86,
            interrupt_controller: None
        })
    );
}

#[test]
fn an_efi_machine_of_arm64_is_refused_and_a_boot_disk_of_another_architecture_too() {
    let mut state = at(8);
    worker(&mut state, "w-arm", ARM);
    empty_disk(&mut state, "dsk-raw");
    let refusal = refused(&efi(&mut state, "m-1", "dsk-raw", Some(ARM))).clone();
    assert_eq!(refusal.detail_type, "virtax.machine.NoFirmwareThere");
    assert!(
        state
            .table::<Machines>()
            .get(&String::from("m-1"))
            .is_none(),
        "nothing is made"
    );
    image_disk(&mut state, "dsk-arm", Some(ARM));
    let other = refused(&efi(&mut state, "m-2", "dsk-arm", Some(X86))).clone();
    assert_eq!(other.detail_type, "virtax.machine.OtherArchitecture");
    let detail: model::OtherArchitecture = other.decode().expect("its detail");
    assert_eq!(
        (
            detail.disk.as_str(),
            detail.disk_architecture,
            detail.machine
        ),
        ("dsk-arm", ARM, X86)
    );
}

#[test]
fn a_point_carries_its_machine_s_needs_and_a_copy_its_disk_s_architecture() {
    let mut state = at(8);
    worker(&mut state, "w-arm", ARM);
    image_disk(&mut state, "dsk-arm", Some(ARM));
    let copy: model::Disk = done(&apply_to(
        &mut state,
        change(Change::CopyDisk(proto::CopyDisk {
            id: String::from("dsk-copy"),
            disk: String::from("dsk-arm"),
            live: String::from("dsk-copy-live"),
            source_live: String::from("dsk-arm-live-2"),
            ..Default::default()
        })),
    ));
    assert_eq!(copy.architecture, Some(ARM));
    done::<proto::Placed>(&oci(&mut state, "m-1", "dsk-arm", ""));
    done::<proto::Placed>(&apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from("m-1"),
                to: Phase::Running as i32,
                on: String::from("w-arm"),
            })),
            ..Default::default()
        })),
    ));
    done::<model::Point>(&apply_to(
        &mut state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m-1"),
            point: String::from("pnt-1"),
            disks: vec![proto::CapturedDisk {
                name: String::from(crate::apply::BOOT_BLOCK),
                disk: String::from("dsk-pnt"),
                live: String::from("dsk-arm-live-3"),
            }],
            ..Default::default()
        })),
    ));
    let point = state
        .table::<Points>()
        .get(&String::from("pnt-1"))
        .cloned()
        .expect("captured");
    assert_eq!(
        point.needs,
        Some(Needs {
            architecture: ARM,
            interrupt_controller: None
        })
    );
    let frozen = state
        .table::<Disks>()
        .get(&String::from("dsk-pnt"))
        .cloned()
        .expect("its disk");
    assert_eq!(frozen.architecture, Some(ARM));
}

#[test]
fn below_the_eighth_rules_nothing_of_them_is_kept_and_their_change_is_refused_as_empty() {
    for rules in [6, 7] {
        let mut state = at(rules);
        worker(&mut state, "w-1", X86);
        let said = has(&mut state, "w-1", ARM);
        assert_eq!(
            refused(&said).detail_type,
            "virtax.cluster.Malformed",
            "rules {rules}"
        );
        let disk = image_disk(&mut state, "dsk-1", Some(ARM));
        assert_eq!(
            disk.architecture, None,
            "rules {rules}: what a build before them drops"
        );
        let placed: proto::Placed = done(&oci(&mut state, "m-1", "dsk-1", ""));
        assert_eq!(placed.needs, None, "rules {rules}");
        let member = state
            .table::<Members>()
            .get(&String::from("w-1"))
            .cloned()
            .expect("a member");
        assert_eq!(member.has, None, "rules {rules}");
    }
}

#[test]
fn a_draining_worker_s_machine_that_no_other_worker_covers_stays_and_says_why() {
    let mut state = at(8);
    worker(&mut state, "w-x86", X86);
    worker(&mut state, "w-arm", ARM);
    image_disk(&mut state, "dsk-arm", Some(ARM));
    done::<proto::Placed>(&oci(&mut state, "m-1", "dsk-arm", ""));
    done::<proto::Placed>(&apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from("m-1"),
                to: Phase::Running as i32,
                on: String::from("w-arm"),
            })),
            ..Default::default()
        })),
    ));
    done::<proto::Member>(&apply_to(
        &mut state,
        change(Change::Drain(proto::DrainNode {
            node: String::from("w-arm"),
        })),
    ));
    let stays: proto::Placed = done(&apply_to(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m-1"),
            draining: String::from("w-arm"),
            ..Default::default()
        })),
    ));
    assert_eq!(stays.moving, None, "it stays where it is");
    assert_eq!(stays.on.as_deref(), Some("w-arm"));
    assert_eq!(
        stays.waiting.as_deref(),
        Some(
            "it stays where it is while its worker drains: no worker of arm64 can take the machine: w-arm is draining"
        )
    );
    let member = state
        .table::<Members>()
        .get(&String::from("w-arm"))
        .cloned()
        .expect("a member");
    assert_eq!(
        member.membership(),
        proto::Membership::Draining,
        "and the worker is not drained while it has the machine"
    );
}

#[path = "gic_tests.rs"]
mod gic;

#[path = "plug_tests.rs"]
mod plug;

#[path = "has_tests.rs"]
mod has_at_join;
