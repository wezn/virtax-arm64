//! From the twelfth rules: a worker's word that its local store lost the
//! newest writes of a disk it still holds, and what a lost disk is refused.

use super::{Applied, Disks, Is, Refusal, State, Volumes, model, noted, proto, volume};

/// A worker's word `lost`, said by `by`: taken only while `by` holds the
/// volume, has it open nowhere, the volume is not marked, and its live layer
/// is the one the word names. Taken, the disk is marked lost by `by`, and
/// `by` goes on holding it: no other worker can take it. Any other word
/// changes nothing.
pub(super) fn said(state: &mut State, lost: &proto::reported::Lost, by: &str) -> Applied {
    let takes = volume(state, &lost.volume).is_some_and(|known| {
        known.held.as_deref() == Some(by)
            && known.open.is_none()
            && known.lost.is_none()
            && live_of(known) == Some(lost.live.as_str())
    });
    if !takes {
        tracing::info!(
            volume = lost.volume,
            by,
            "a word that a disk is lost changes nothing: its worker no longer holds it, has it open, it is marked already, or it has another live layer"
        );
        return noted();
    }
    mark(state, &lost.volume, Some(String::from(by)));
    // From the fourteenth rules a disk its worker said lost does not hold
    // that worker's drain: a drain that waited for it alone ends.
    if crate::rules::fourteenth(state) {
        super::settle_drains(state);
    }
    noted()
}

/// A worker's word `found`, said by `by`: taken only while the disk is
/// marked lost by `by`, `by` holds it, and its live layer is the one the
/// word names. Taken, the mark is lifted and the disk is `by`'s as it was;
/// any other word changes nothing.
pub(super) fn found(state: &mut State, found: &proto::reported::Found, by: &str) -> Applied {
    let takes = volume(state, &found.volume).is_some_and(|known| {
        known.lost.as_deref() == Some(by)
            && known.held.as_deref() == Some(by)
            && live_of(known) == Some(found.live.as_str())
    });
    if !takes {
        tracing::info!(
            volume = found.volume,
            by,
            "a word that a disk is found changes nothing: it is not marked lost by that worker, or it has another live layer"
        );
        return noted();
    }
    mark(state, &found.volume, None);
    noted()
}

fn live_of(volume: &proto::Volume) -> Option<&str> {
    volume
        .chain
        .last()
        .filter(|top| top.is() == Is::Live)
        .map(|top| top.layer.as_str())
}

pub(super) fn mark(state: &mut State, disk: &str, by: Option<String>) {
    state.update::<Volumes, _>(&String::from(disk), |volume| volume.lost.clone_from(&by));
    state.update::<Disks, _>(&String::from(disk), |known| known.lost = by);
}

/// Why `disk` is refused as a block, a copy's source or part of a capture,
/// grown, or a machine that has it started or woken: its worker said its local store
/// lost the disk's newest writes, and has not said it found them. Control
/// asks it before it proposes; the change asks it again from the twelfth
/// rules. A disk marked so is removed though its worker holds it.
pub fn lost(state: &State, disk: &str) -> Option<model::DiskLost> {
    let worker = state
        .table::<Disks>()
        .get(&String::from(disk))?
        .lost
        .clone()?;
    Some(model::DiskLost {
        disk: String::from(disk),
        worker,
    })
}

/// [`lost`] of the first of `machine`'s disks that is lost: a machine that
/// has one is not started, woken or captured. None for a machine `state`
/// does not have.
pub fn of_machine(state: &State, machine: &str) -> Option<model::DiskLost> {
    let machine = super::machine_of(state, machine)?;
    super::disks_of(machine)
        .iter()
        .find_map(|disk| lost(state, disk))
}

/// [`lost`] as the change asks it: from the twelfth rules, for each of
/// `disks`.
pub(super) fn refused<'a>(
    state: &State,
    disks: impl IntoIterator<Item = &'a str>,
) -> Result<(), Refusal> {
    if !crate::rules::twelfth(state) {
        return Ok(());
    }
    match disks.into_iter().find_map(|disk| lost(state, disk)) {
        Some(refusal) => Err(refusal.into()),
        None => Ok(()),
    }
}
