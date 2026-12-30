//! Whether a machine's memory fits on this host, where nothing puts memory
//! away: a machine started over layers takes the pages it writes in its own
//! layer and keeps those of the layers under it, so it may take its own
//! memory and theirs both.

use std::collections::BTreeSet;

use crate::memory::Memory;
use crate::names::{MemoryLayerName, NodeName};
use crate::state::State;

/// What a machine about to be made here takes of the host's memory at
/// most: its own memory, and the layers under it this worker does not have
/// yet, each counted by the segments the pool keeps it in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Takes {
    pub own: u64,
    pub under: u64,
}

impl Takes {
    /// A layer is here when the record has it on `node` or the host module
    /// holds pages of it; one the record does not know counts for nothing.
    pub fn of<'a>(
        state: &State,
        memory: &dyn Memory,
        node: &NodeName,
        own: u64,
        under: impl IntoIterator<Item = &'a MemoryLayerName>,
    ) -> Self {
        let under: BTreeSet<&MemoryLayerName> = under.into_iter().collect();
        let under = under
            .into_iter()
            .filter(|layer| !memory.held(layer).is_ok_and(|bytes| bytes > 0))
            .filter_map(|layer| state.memory.get(layer))
            .filter(|found| !found.here.contains(node))
            .map(|found| {
                u64::try_from(found.segments.len())
                    .unwrap_or(u64::MAX)
                    .saturating_mul(state.segment)
            })
            .fold(0, u64::saturating_add);
        Self { own, under }
    }

    pub fn all(self) -> u64 {
        self.own.saturating_add(self.under)
    }

    /// Why the machine is not made here when the host has `available` bytes
    /// it could still give: none when it fits.
    pub fn refused(self, available: u64) -> Option<String> {
        (self.all() > available).then(|| {
            format!(
                "the host has too little memory for it: it may take {} GiB, {} GiB of its own and {} GiB of the memory it starts over that this worker does not have yet, and the host has {} GiB available",
                gib(self.all()),
                gib(self.own),
                gib(self.under),
                gib(available)
            )
        })
    }
}

pub(crate) fn gib(bytes: u64) -> String {
    #[expect(
        clippy::cast_precision_loss,
        reason = "bytes of memory are far below 2^53"
    )]
    let gib = bytes as f64 / f64::from(1u32 << 30);
    format!("{gib:.2}")
}

#[cfg(test)]
#[path = "fits_tests.rs"]
mod tests;
