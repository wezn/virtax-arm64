//! A machine running through an upgrade keeps the device a build before
//! made for its net: the one this worker's record lists for it, under the
//! name that build gave it. A net whose name collided with it is given
//! another.

use super::*;

/// Two nets of two machines whose names builds before gave them are the
/// same under `prefix`.
fn colliding(prefix: &str) -> (String, String) {
    let mut seen = BTreeMap::new();
    for at in 0.. {
        let machine = format!("mch-upgraded-{at}");
        if let Some(other) = seen.insert(
            crate::taps::first(prefix, &machine, "eth0"),
            machine.clone(),
        ) {
            return (other, machine);
        }
    }
    unreachable!()
}

#[test]
fn a_net_of_a_machine_held_through_an_upgrade_keeps_its_device_and_one_that_collides_has_another() {
    let prefix = "virtax-upgrad";
    let (running, coming) = colliding(prefix);
    let made_before = crate::taps::first(prefix, &running, "eth0");
    let mut held = Held(BTreeMap::new());
    held.0.insert(
        MachineId::from(running.as_str()),
        HeldMachine {
            taps: vec![made_before.clone()],
            ..HeldMachine::default()
        },
    );
    let taps = crate::taps::Taps::from(prefix);
    let there = |tap: &str| tap == made_before;
    adopt_nets(
        &held,
        &MachineId::from(running.as_str()),
        [String::from("eth0")].iter(),
        &taps,
        &there,
    );
    assert_eq!(
        taps.name(&running, "eth0"),
        made_before,
        "the running machine keeps the device the build before made"
    );
    let given = taps.allot(&coming, "eth0", &[], &there).expect("allotted");
    assert_ne!(
        given, made_before,
        "a net that collides with it has another"
    );
    adopt_nets(
        &held,
        &MachineId::from(coming.as_str()),
        [String::from("eth0")].iter(),
        &taps,
        &there,
    );
    assert_eq!(
        taps.name(&coming, "eth0"),
        given,
        "a machine the record does not list a device for adopts none"
    );
}
