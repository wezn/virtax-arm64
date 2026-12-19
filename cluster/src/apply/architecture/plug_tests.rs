//! A device plugged into or taken from an arm64 machine is taken as for any
//! machine, whatever its phase: while its guest cannot be told yet, it is
//! its worker's vmm that waits, never the cluster that refuses.

use super::*;

fn plugged(state: &mut State, machine: &str, block: &str, disk: &str) -> Outcome {
    apply_to(
        state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from(machine),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from(block),
                    disk: String::from(disk),
                    mount_at: None,
                })),
            }),
        })),
    )
}

fn unplugged(state: &mut State, machine: &str, block: &str) -> Outcome {
    apply_to(
        state,
        change(Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from(machine),
            name: String::from(block),
        })),
    )
}

fn reported(state: &mut State, machine: &str, to: Phase, on: &str) {
    let _ = apply_to(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from(machine),
                to: to as i32,
                on: String::from(on),
            })),
            ..Default::default()
        })),
    );
}

fn has_block(placed: &proto::Placed, name: &str) -> bool {
    placed
        .shape
        .iter()
        .flat_map(|shape| &shape.devices)
        .any(|device| {
            matches!(&device.kind, Some(model::device::Kind::Block(block)) if block.name == name)
        })
}

#[test]
fn an_arm64_machine_just_made_takes_a_device_at_once() {
    let mut state = at(8);
    worker(&mut state, "w-arm", ARM);
    image_disk(&mut state, "dsk-arm", Some(ARM));
    empty_disk(&mut state, "dsk-data");
    done::<proto::Placed>(&oci(&mut state, "m-1", "dsk-arm", ""));
    let taken: proto::Placed = done(&plugged(&mut state, "m-1", "data", "dsk-data"));
    assert!(has_block(&taken, "data"));
}

#[test]
fn an_arm64_machine_that_runs_or_is_paused_takes_and_gives_up_a_device() {
    let mut state = at(8);
    worker(&mut state, "w-arm", ARM);
    image_disk(&mut state, "dsk-arm", Some(ARM));
    empty_disk(&mut state, "dsk-data");
    empty_disk(&mut state, "dsk-more");
    done::<proto::Placed>(&oci(&mut state, "m-1", "dsk-arm", ""));
    reported(&mut state, "m-1", Phase::Running, "w-arm");
    let taken: proto::Placed = done(&plugged(&mut state, "m-1", "data", "dsk-data"));
    assert!(has_block(&taken, "data"));
    let given_up: proto::Placed = done(&unplugged(&mut state, "m-1", "data"));
    assert!(!has_block(&given_up, "data"));

    reported(&mut state, "m-1", Phase::Paused, "w-arm");
    let taken: proto::Placed = done(&plugged(&mut state, "m-1", "more", "dsk-more"));
    assert!(has_block(&taken, "more"));
    done::<proto::Placed>(&unplugged(&mut state, "m-1", "more"));
}
