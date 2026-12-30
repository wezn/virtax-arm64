use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

use crate::names::MachineId;
use crate::waiting::{self, Source};

/// The reason last said for each thing that waits, so that a reason is said
/// once, and again only when it changes.
fn last() -> &'static Mutex<BTreeMap<String, String>> {
    static LAST: OnceLock<Mutex<BTreeMap<String, String>>> = OnceLock::new();
    LAST.get_or_init(Mutex::default)
}

fn new(key: String, why: &str) -> bool {
    last().lock().is_ok_and(|mut last| {
        let changed = last.get(&key).is_none_or(|before| before != why);
        if changed {
            last.insert(key, why.to_owned());
        }
        changed
    })
}

fn over(key: &str) -> bool {
    last()
        .lock()
        .is_ok_and(|mut last| last.remove(key).is_some())
}

/// Says why a guest service of `machine` cannot be started: in the worker's
/// log, and among the machine's reasons in its `waiting`.
pub fn machine_waits(machine: &MachineId, why: &str) {
    if new(format!("machine {machine}"), why) {
        tracing::warn!(%machine, why, "a guest service of the machine cannot be started");
    }
    waiting::says(machine, Source::GuestServices, why);
}

/// Says that nothing holds `machine`'s guest services back any more, when
/// something was said to.
pub fn machine_goes_on(machine: &MachineId) {
    if over(&format!("machine {machine}")) {
        tracing::info!(%machine, "the machine's guest services can all be started");
    }
    waiting::over(machine, Source::GuestServices);
}

/// Says why a host service cannot start; like [`machine_waits`], the one place
/// it is said.
pub fn host_service_waits(service: &str, why: &str) {
    if new(format!("host service {service}"), why) {
        tracing::warn!(service, why, "a host service cannot start");
    }
}

/// Says what a host service runs without, and why, once and again only
/// when the reason changes: it starts, without `what`.
pub fn host_service_without(service: &str, what: &str, why: &str) {
    if new(format!("host service {service} {what}"), why) {
        tracing::warn!(
            service,
            what,
            why,
            "a host service runs without something it may be given"
        );
    }
}

/// Says that a host service has `what` again, when it was said it had not.
pub fn host_service_has(service: &str, what: &str) {
    if over(&format!("host service {service} {what}")) {
        tracing::info!(service, what, "a host service has it again");
    }
}

/// Says that nothing holds `service` back any more.
pub fn host_service_goes_on(service: &str) {
    if over(&format!("host service {service}")) {
        tracing::info!(service, "a host service can start again");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_guest_service_that_cannot_start_holds_its_machine_until_it_can() {
        let machine = MachineId::from("mch_said_once");
        machine_goes_on(&machine);
        assert!(!waiting::holds(&machine, Source::GuestServices));
        machine_waits(&machine, "the files of try-echo are not on this worker yet");
        machine_waits(&machine, "the files of try-echo could not be added");
        assert!(waiting::holds(&machine, Source::GuestServices));
        machine_goes_on(&machine);
        assert!(!waiting::holds(&machine, Source::GuestServices));
    }
}
