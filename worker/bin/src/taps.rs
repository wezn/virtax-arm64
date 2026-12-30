//! The devices of machines' nets on this worker: each net has one of its
//! own, its name allotted by the worker and kept with the net, across the
//! worker's own restart, so that two nets never share one, whatever their
//! machines and their own names are.
//!
//! A name is the taps' prefix and the first hex digits of a hash of the
//! net's machine and name. The first tried for a net is the one builds
//! before allotting gave it, so that a machine running through an upgrade
//! keeps its device; a name held by another net, or that of a device on the
//! host the worker did not allot to the net, is passed over for the next.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::work::durable::{self, Keeping, Steps};

/// How many of a net's names a device listed for its machine is looked for
/// among, as the net's own.
const LISTED_AMONG: u32 = 64;

/// How many of a net's names are tried before it is said that none is free:
/// far more than the nets one worker holds could pass over.
const TRIED_AT_MOST: u32 = 1 << 16;

/// Linux's longest name of a device, less its nul.
pub const DEVICE_NAME: usize = 15;

/// A net of a machine, under the taps' prefix it is named with.
type Key = (String, String, String);

fn key(prefix: &str, machine: &str, net: &str) -> Key {
    (prefix.to_owned(), machine.to_owned(), net.to_owned())
}

/// The first name a net may be given: the one builds before allotting gave
/// it.
#[cfg(test)]
pub fn first(prefix: &str, machine: &str, net: &str) -> String {
    candidate(prefix, machine, net, 0)
}

/// The `tries`-th name a net may be given.
fn candidate(prefix: &str, machine: &str, net: &str, tries: u32) -> String {
    let named = match tries {
        0 => format!("{machine}/{net}"),
        tries => format!("{machine}/{net}#{tries}"),
    };
    let hash = named.bytes().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    let mut name = format!("{prefix}{hash:08x}");
    name.truncate(DEVICE_NAME);
    name
}

/// The names allotted, and where they are kept, and how.
#[derive(Default)]
pub struct Table {
    names: BTreeMap<Key, String>,
    kept: Option<(PathBuf, Arc<dyn Steps>)>,
}

/// Whether the host has a device of that name.
pub type There<'a> = &'a dyn Fn(&str) -> bool;

impl Table {
    /// Keeps the table at `path` from now on, through `steps`, synced (the
    /// worker's records' way), taking what it holds: what the worker allotted
    /// before its restart.
    pub fn keep_at(&mut self, path: &Path, steps: Arc<dyn Steps>) -> anyhow::Result<()> {
        let kept: Option<Vec<(String, String, String, String)>> =
            durable::read_kept_as(path, "the names of this worker's taps")?;
        for (prefix, machine, net, name) in kept.unwrap_or_default() {
            self.names.insert((prefix, machine, net), name);
        }
        self.kept = Some((path.to_owned(), steps));
        Ok(())
    }

    fn keep(&self) -> anyhow::Result<()> {
        let Some((path, steps)) = &self.kept else {
            return Ok(());
        };
        let kept: Vec<(&str, &str, &str, &str)> = self
            .names
            .iter()
            .map(|((prefix, machine, net), name)| {
                (
                    prefix.as_str(),
                    machine.as_str(),
                    net.as_str(),
                    name.as_str(),
                )
            })
            .collect();
        durable::replace(
            steps.as_ref(),
            path,
            &serde_json::to_vec(&kept)?,
            Keeping::Synced,
        )
        .map_err(|error| anyhow::anyhow!("the names of this worker's taps are not kept: {error}"))
    }

    fn held(&self, name: &str) -> bool {
        self.names.values().any(|held| held == name)
    }

    /// The name the net would be given now: one of its own names that
    /// `listed` has (the devices this worker's record lists for its machine)
    /// and no other net holds, or else the first no other net holds and no
    /// device on the host has.
    fn free(
        &self,
        prefix: &str,
        machine: &str,
        net: &str,
        listed: &[String],
        there: There<'_>,
    ) -> Option<String> {
        (0..LISTED_AMONG)
            .map(|tries| candidate(prefix, machine, net, tries))
            .find(|name| listed.contains(name) && !self.held(name))
            .or_else(|| {
                (0..TRIED_AT_MOST)
                    .map(|tries| candidate(prefix, machine, net, tries))
                    .find(|name| !self.held(name) && !there(name))
            })
    }

    /// The name a net allotted none would be given, by what the table holds
    /// alone: the host is looked at only as one is allotted, so that a net
    /// is named the same before its device is made and after.
    fn unallotted(&self, prefix: &str, machine: &str, net: &str) -> String {
        (0..TRIED_AT_MOST)
            .map(|tries| candidate(prefix, machine, net, tries))
            .find(|name| !self.held(name))
            .unwrap_or_else(|| candidate(prefix, machine, net, TRIED_AT_MOST))
    }

    /// The name of the device of net `net` of `machine`: the one allotted
    /// to it, or the one it would be given now. Nothing is allotted.
    pub fn name(&self, prefix: &str, machine: &str, net: &str) -> String {
        match self.names.get(&key(prefix, machine, net)) {
            Some(name) => name.clone(),
            None => self.unallotted(prefix, machine, net),
        }
    }

    /// Allots the net a device's name, kept with it from now on, unless it
    /// has one. A device on the host is taken as the net's own only under a
    /// name of its own that `listed` has: the devices this worker's record
    /// lists for its machine, as a build before, or a table lost, left them.
    pub fn allot(
        &mut self,
        prefix: &str,
        machine: &str,
        net: &str,
        listed: &[String],
        there: There<'_>,
    ) -> anyhow::Result<String> {
        let key = key(prefix, machine, net);
        if let Some(name) = self.names.get(&key) {
            return Ok(name.clone());
        }
        let name = self.free(prefix, machine, net, listed, there).ok_or_else(|| {
            anyhow::anyhow!(
                "net {net} of {machine} has no device's name of its own here: the first {TRIED_AT_MOST} it may be given are each another net's or a device's this worker did not make for it"
            )
        })?;
        self.names.insert(key, name.clone());
        self.keep()?;
        Ok(name)
    }

    /// Lets go the names of the machines `holds` does not say this worker
    /// holds whose device is gone: what a machine gone while the worker was
    /// down left.
    pub fn release_unheld(
        &mut self,
        holds: impl Fn(&str) -> bool,
        there: There<'_>,
    ) -> anyhow::Result<()> {
        let before = self.names.len();
        self.names
            .retain(|(_, machine, _), name| holds(machine) || there(name));
        match self.names.len() == before {
            true => Ok(()),
            false => self.keep(),
        }
    }

    /// Lets the name `name` go, with its net's device.
    pub fn release(&mut self, name: &str) -> anyhow::Result<()> {
        let before = self.names.len();
        self.names.retain(|_, held| held != name);
        match self.names.len() == before {
            true => Ok(()),
            false => self.keep(),
        }
    }
}

/// A worker's taps: the prefix their names begin with, and the table of
/// the names it allotted.
#[derive(Clone)]
pub struct Taps {
    prefix: String,
    table: Arc<Mutex<Table>>,
}

impl std::fmt::Debug for Taps {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_tuple("Taps").field(&self.prefix).finish()
    }
}

impl From<String> for Taps {
    fn from(prefix: String) -> Self {
        Self {
            prefix,
            table: Arc::default(),
        }
    }
}

impl From<&str> for Taps {
    fn from(prefix: &str) -> Self {
        Self::from(prefix.to_owned())
    }
}

impl Taps {
    pub fn table(&self) -> std::sync::MutexGuard<'_, Table> {
        self.table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The name of the device of net `net` of `machine` on this worker.
    pub fn name(&self, machine: &str, net: &str) -> String {
        self.table().name(&self.prefix, machine, net)
    }

    /// Allots net `net` of `machine` its device's name ([`Table::allot`]).
    pub fn allot(
        &self,
        machine: &str,
        net: &str,
        listed: &[String],
        there: There<'_>,
    ) -> anyhow::Result<String> {
        self.table()
            .allot(&self.prefix, machine, net, listed, there)
    }

    /// Lets the name of the device `tap` go, with the device: said, never
    /// failing what took the device away.
    pub fn release(&self, tap: &str) {
        let released = self.table().release(tap);
        if let Err(error) = released {
            tracing::warn!(%tap, "{error:#}");
        }
    }
}

#[cfg(test)]
#[path = "taps_tests.rs"]
mod tests;
