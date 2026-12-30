use std::collections::{BTreeMap, BTreeSet};

use super::Takes;
use crate::memory::{Made, Memory, Outcome, Received};
use crate::names::{MemoryLayerName, NodeName, RegionName};
use crate::state::{MemoryLayer, Placed, State};

const MIB: u64 = 1 << 20;

/// A host module that holds the bytes named of each layer, and nothing else.
struct Holding(BTreeMap<MemoryLayerName, u64>);

impl Memory for Holding {
    fn create(&self, _: u64, _: &[MemoryLayerName], _: &MemoryLayerName) -> anyhow::Result<Made> {
        unreachable!()
    }
    fn map(&self, _: &RegionName, _: &str, _: u64) -> anyhow::Result<()> {
        unreachable!()
    }
    fn freeze(&self, _: &RegionName, _: &MemoryLayerName) -> anyhow::Result<Made> {
        unreachable!()
    }
    fn merge(
        &self,
        _: &RegionName,
        _: &[MemoryLayerName],
        _: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        unreachable!()
    }
    fn receive(&self, _: &MemoryLayerName, _: u64) -> anyhow::Result<Received> {
        unreachable!()
    }
    fn remove(&self, _: &RegionName) -> anyhow::Result<Outcome> {
        unreachable!()
    }
    fn forget(&self, _: &MemoryLayerName) -> anyhow::Result<Outcome> {
        unreachable!()
    }
    fn held(&self, layer: &MemoryLayerName) -> anyhow::Result<u64> {
        self.0
            .get(layer)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("no such layer {layer}"))
    }
    fn write(&self, _: &str, _: u64, _: &[u8]) -> anyhow::Result<()> {
        unreachable!()
    }
    fn zero(&self, _: &str, _: u64, _: u64) -> anyhow::Result<()> {
        unreachable!()
    }
    fn unmap(&self, _: &str) {}
}

fn node() -> NodeName {
    "worker".into()
}

/// A layer the pool keeps in `segments` segments of 64 MiB, of a region of
/// `size`, on the workers `here`.
fn layer(
    state: &mut State,
    name: &str,
    size: u64,
    segments: u64,
    here: &[&str],
) -> MemoryLayerName {
    let name = MemoryLayerName::from(name);
    state.memory.insert(
        name.clone(),
        MemoryLayer {
            size,
            segments: (0..segments)
                .map(|at| Placed {
                    on: "pool".into(),
                    at: at * 64 * MIB,
                    by: node(),
                })
                .collect(),
            whole: true,
            here: here
                .iter()
                .map(|on| NodeName::from(*on))
                .collect::<BTreeSet<_>>(),
        },
    );
    name
}

fn state() -> State {
    State::new(64 * MIB, Vec::new())
}

#[test]
fn a_machine_of_256_mib_started_over_a_point_of_256_mib_not_here_may_take_512_mib() {
    let mut state = state();
    let point = layer(&mut state, "mem-point", 256 * MIB, 4, &[]);
    let takes = Takes::of(
        &state,
        &Holding(BTreeMap::new()),
        &node(),
        256 * MIB,
        [&point],
    );
    assert_eq!(
        takes,
        Takes {
            own: 256 * MIB,
            under: 256 * MIB
        }
    );
    assert_eq!(
        takes.refused(400 * MIB).as_deref(),
        Some(
            "the host has too little memory for it: it may take 0.50 GiB, 0.25 GiB of its own and 0.25 GiB of the memory it starts over that this worker does not have yet, and the host has 0.39 GiB available"
        )
    );
    assert_eq!(takes.refused(512 * MIB), None, "it fits in all it may take");
}

#[test]
fn a_layer_is_counted_by_the_segments_the_pool_keeps_it_in_not_by_its_region() {
    let mut state = state();
    let sparse = layer(&mut state, "mem-sparse", 16 << 30, 2, &[]);
    let takes = Takes::of(
        &state,
        &Holding(BTreeMap::new()),
        &node(),
        16 << 30,
        [&sparse],
    );
    assert_eq!(takes.under, 128 * MIB);
}

#[test]
fn a_layer_here_already_takes_nothing_more() {
    let mut state = state();
    let listed = layer(&mut state, "mem-listed", 256 * MIB, 4, &["worker"]);
    let held = layer(&mut state, "mem-held", 256 * MIB, 4, &[]);
    let elsewhere = layer(&mut state, "mem-elsewhere", 256 * MIB, 4, &["other"]);
    let memory = Holding(BTreeMap::from([(held.clone(), 256 * MIB)]));
    let takes = Takes::of(&state, &memory, &node(), 0, [&listed, &held, &elsewhere]);
    assert_eq!(
        takes.under,
        256 * MIB,
        "only the layer on another worker is brought here"
    );
}

#[test]
fn a_layer_under_two_regions_is_counted_once_and_one_unknown_not_at_all() {
    let mut state = state();
    let point = layer(&mut state, "mem-point", 256 * MIB, 4, &[]);
    let unknown = MemoryLayerName::from("mem-unknown");
    let takes = Takes::of(
        &state,
        &Holding(BTreeMap::new()),
        &node(),
        0,
        [&point, &point, &unknown],
    );
    assert_eq!(takes.under, 256 * MIB);
}
