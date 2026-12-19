//! The interrupt controller, the second key of what a machine needs on
//! arm64: a GICv3 with its ITS, or a GICv2.

use super::*;
use virtax_machine::proto::InterruptController;

const V3: i32 = InterruptController::GicV3 as i32;
const V2: i32 = InterruptController::GicV2 as i32;

/// An arm64 worker that gives `controllers`; nothing said is a GICv3
/// alone, as before a GICv2 was known.
fn arm_worker(state: &mut State, name: &str, controllers: &[i32]) {
    worker(state, name, ARM);
    done::<proto::Noted>(&apply_to(
        state,
        change(Change::HasSaid(proto::HasSaid {
            node: String::from(name),
            has: Some(Has {
                architecture: ARM,
                interrupt_controllers: controllers.to_vec(),
            }),
        })),
    ));
}

fn sized(cpus: u32, most: Option<u32>) -> Option<model::Size> {
    Some(model::Size {
        cpus,
        memory: 1 << 28,
        most: most.map(|most| model::MostGiven {
            cpus: Some(most),
            memory: Some(1 << 28),
        }),
    })
}

fn made(
    state: &mut State,
    id: &str,
    disk: &str,
    controller: Option<i32>,
    size: Option<model::Size>,
) -> Outcome {
    apply_to(
        state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            start: Some(model::Start {
                from: Some(model::start::From::Oci(Box::new(model::FromOci {
                    interrupt_controller: controller,
                    disk: String::from(disk),
                    size,
                    inside: None,
                }))),
            }),
            ..Default::default()
        })),
    )
}

fn runs(state: &mut State, machine: &str, on: &str) {
    done::<proto::Placed>(&apply_to(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from(machine),
                to: Phase::Running as i32,
                on: String::from(on),
            })),
            ..Default::default()
        })),
    ));
}

fn moved(state: &mut State, machine: &str, to: &str) -> Outcome {
    apply_to(
        state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from(machine),
            to: String::from(to),
            ..Default::default()
        })),
    )
}

#[test]
fn a_worker_covers_a_controller_it_gives_and_one_that_gives_both_covers_either() {
    let needs = |controller: Option<i32>| Needs {
        architecture: ARM,
        interrupt_controller: controller,
    };
    let gives = |controllers: Vec<i32>| Has {
        architecture: ARM,
        interrupt_controllers: controllers,
    };
    assert!(
        covers(&gives(Vec::new()), needs(None)).is_empty(),
        "a GICv3 alone, as before"
    );
    assert!(covers(&gives(vec![V3, V2]), needs(None)).is_empty());
    assert!(covers(&gives(vec![V3, V2]), needs(Some(V2))).is_empty());
    assert!(covers(&gives(vec![V2]), needs(Some(V2))).is_empty());
    assert_eq!(
        covers(&gives(Vec::new()), needs(Some(V2))),
        vec![Lacking {
            key: Some(lacking::Key::InterruptController(
                model::InterruptControllerLacking {
                    has: vec![V3],
                    needs: V2,
                }
            )),
        }]
    );
    assert_eq!(
        covers(&gives(vec![V2]), needs(None)),
        vec![Lacking {
            key: Some(lacking::Key::InterruptController(
                model::InterruptControllerLacking {
                    has: vec![V2],
                    needs: V3,
                }
            )),
        }]
    );
    let x86 = Has {
        architecture: X86,
        interrupt_controllers: Vec::new(),
    };
    assert_eq!(
        covers(&x86, needs(Some(V2))).len(),
        1,
        "the architecture alone is lacking"
    );
}

#[test]
fn a_machine_whose_caller_says_none_gets_a_gicv3_where_a_worker_gives_one_else_a_gicv2() {
    let mut pis = at(8);
    arm_worker(&mut pis, "pi-1", &[V2]);
    arm_worker(&mut pis, "pi-2", &[V2]);
    image_disk(&mut pis, "dsk", Some(ARM));
    let placed: proto::Placed = done(&made(&mut pis, "m-1", "dsk", None, size()));
    assert_eq!(
        placed.needs.and_then(|needs| needs.interrupt_controller),
        Some(V2)
    );

    let mut mixed = at(8);
    arm_worker(&mut mixed, "pi-1", &[V2]);
    arm_worker(&mut mixed, "w-v3", &[]);
    image_disk(&mut mixed, "dsk", Some(ARM));
    let placed: proto::Placed = done(&made(&mut mixed, "m-1", "dsk", None, size()));
    assert_eq!(
        placed.needs.and_then(|needs| needs.interrupt_controller),
        None,
        "a GICv3 is kept as nothing, as before"
    );
    assert_eq!(placed.on.as_deref(), Some("w-v3"));

    let mut none = at(8);
    worker(&mut none, "w-x86", X86);
    assert_eq!(controller_not_said(&none), InterruptController::GicV3);
}

#[test]
fn a_gicv2_machine_goes_only_where_a_gicv2_is_given_and_says_why_when_none_can_take_it() {
    let mut state = at(8);
    arm_worker(&mut state, "w-v3", &[]);
    arm_worker(&mut state, "w-both", &[V3, V2]);
    image_disk(&mut state, "dsk-1", Some(ARM));
    let placed: proto::Placed = done(&made(&mut state, "m-1", "dsk-1", Some(V2), size()));
    assert_eq!(placed.on.as_deref(), Some("w-both"));

    image_disk(&mut state, "dsk-2", Some(ARM));
    let named = apply_to(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m-2"),
            start: Some(model::Start {
                from: Some(model::start::From::Oci(Box::new(model::FromOci {
                    interrupt_controller: Some(V2),
                    disk: String::from("dsk-2"),
                    size: size(),
                    inside: None,
                }))),
            }),
            on: String::from("w-v3"),
            ..Default::default()
        })),
    );
    let (words, detail) = why(&named);
    assert_eq!(words, "w-v3 gives gic-v3 and the machine needs gic-v2");
    assert_eq!(detail.lacks.len(), 1);

    done::<proto::Member>(&apply_to(
        &mut state,
        change(Change::Exclude(proto::ExcludeNode {
            node: String::from("w-both"),
        })),
    ));
    let (words, _) = why(&made(&mut state, "m-3", "dsk-2", Some(V2), size()));
    assert_eq!(
        words,
        "no worker of arm64 with a gic-v2 can take the machine: w-both is excluded"
    );

    let mut only_v3 = at(8);
    arm_worker(&mut only_v3, "w-v3", &[]);
    image_disk(&mut only_v3, "dsk", Some(ARM));
    let (words, _) = why(&made(&mut only_v3, "m-1", "dsk", Some(V2), size()));
    assert_eq!(words, "no worker of arm64 gives a gic-v2");
}

#[test]
fn a_gicv3_machine_among_gicv3_workers_is_refused_in_the_words_it_was_before() {
    let mut state = at(8);
    worker(&mut state, "w-x86", X86);
    arm_worker(&mut state, "w-arm", &[]);
    done::<proto::Member>(&apply_to(
        &mut state,
        change(Change::Exclude(proto::ExcludeNode {
            node: String::from("w-arm"),
        })),
    ));
    image_disk(&mut state, "dsk", Some(ARM));
    let (words, _) = why(&made(&mut state, "m-1", "dsk", None, size()));
    assert_eq!(
        words,
        "no worker of arm64 can take the machine: w-arm is excluded"
    );
}

#[test]
fn a_gicv2_machine_has_at_most_8_processors_at_making_and_at_a_resize() {
    let mut state = at(8);
    arm_worker(&mut state, "pi-1", &[V2]);
    for (id, size) in [("m-9", sized(9, None)), ("m-most", sized(2, Some(9)))] {
        image_disk(&mut state, &format!("dsk-{id}"), Some(ARM));
        let refusal = refused(&made(&mut state, id, &format!("dsk-{id}"), Some(V2), size)).clone();
        assert_eq!(refusal.detail_type, "virtax.machine.GicV2Processors");
        assert_eq!(
            refusal.reason,
            "a machine with a gic-v2 has at most 8 processors"
        );
        let detail: model::GicV2Processors = refusal.decode().expect("its detail");
        assert_eq!(detail.cpus, 9);
    }
    image_disk(&mut state, "dsk-ok", Some(ARM));
    done::<proto::Placed>(&made(&mut state, "m-ok", "dsk-ok", None, sized(2, Some(8))));
    runs(&mut state, "m-ok", "pi-1");
    let grown = apply_to(
        &mut state,
        change(Change::ResizeMachine(proto::ResizeMachine {
            machine: String::from("m-ok"),
            cpus: Some(9),
            memory: None,
        })),
    );
    assert_eq!(refused(&grown).detail_type, "virtax.machine.OverMost");
}

#[test]
fn an_interrupt_controller_said_for_an_x86_64_machine_is_refused() {
    let mut state = at(8);
    worker(&mut state, "w-x86", X86);
    image_disk(&mut state, "dsk", None);
    let refusal = refused(&made(&mut state, "m-1", "dsk", Some(V3), size())).clone();
    assert_eq!(
        refusal.detail_type,
        "virtax.machine.NoInterruptControllerThere"
    );
    assert_eq!(
        refusal.reason,
        "only an arm64 machine has an interrupt controller to choose"
    );
}

#[test]
fn a_gicv2_machine_moves_between_gicv2_workers_and_never_to_a_gicv3_alone() {
    let mut state = at(8);
    arm_worker(&mut state, "pi-1", &[V2]);
    arm_worker(&mut state, "pi-2", &[V2]);
    arm_worker(&mut state, "w-v3", &[]);
    image_disk(&mut state, "dsk", Some(ARM));
    let placed: proto::Placed = done(&made(&mut state, "m-1", "dsk", Some(V2), size()));
    let on = placed.on.clone().expect("placed");
    runs(&mut state, "m-1", &on);
    let (words, _) = why(&moved(&mut state, "m-1", "w-v3"));
    assert_eq!(words, "w-v3 gives gic-v3 and the machine needs gic-v2");
    let other = match on.as_str() {
        "pi-1" => "pi-2",
        _ => "pi-1",
    };
    let moving: proto::Placed = done(&moved(&mut state, "m-1", other));
    assert_eq!(moving.moving.as_deref(), Some(other));
}

#[test]
fn a_point_of_a_gicv2_machine_makes_gicv2_machines() {
    let mut state = at(8);
    arm_worker(&mut state, "pi-1", &[V2]);
    arm_worker(&mut state, "w-v3", &[]);
    image_disk(&mut state, "dsk", Some(ARM));
    done::<proto::Placed>(&made(&mut state, "m-1", "dsk", Some(V2), size()));
    let machine = state
        .table::<Machines>()
        .get(&String::from("m-1"))
        .cloned()
        .expect("made");
    let point = model::Point {
        needs: machine.needs,
        ..Default::default()
    };
    assert_eq!(
        needed(point_needs_of(&point)),
        Some(InterruptController::GicV2)
    );
}
