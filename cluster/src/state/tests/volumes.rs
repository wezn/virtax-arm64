use std::collections::BTreeMap;

use prost::Message;

use super::State;
use super::derived::{Dice, fed_is_built_again};
use crate::proto;
use crate::state::{Derived, LayerKey, LayerRef, Layers, VolumeByHolder, VolumeByLayer, Volumes};

const NAMES: [&str; 6] = ["d-f", "d-a", "d-e", "d-b", "d-d", "d-c"];
const LAYERS: [&str; 5] = ["l-4", "l-0", "l-3", "l-1", "l-2"];
const WORKERS: [&str; 3] = ["w2", "w0", "w1"];

fn volume(dice: &mut Dice) -> proto::Volume {
    proto::Volume {
        lost: None,
        captures: Vec::new(),
        name: String::from(NAMES[dice.roll(6) as usize]),
        size: dice.roll(4) << 30,
        chain: (0..dice.roll(5))
            .map(|_| proto::ChainLayer {
                layer: String::from(LAYERS[dice.roll(5) as usize]),
                is: i32::from(dice.roll(3) == 0),
            })
            .collect(),
        open: (dice.roll(3) == 0).then(|| String::from(WORKERS[dice.roll(3) as usize])),
        held: (dice.roll(2) == 0).then(|| String::from(WORKERS[dice.roll(3) as usize])),
        left: None,
    }
}

/// Each value an index of the volumes holds, with its keys, worked out by
/// walking every row.
fn scanned(
    state: &State,
    values: impl Fn(&proto::Volume) -> Vec<String>,
) -> Vec<(String, Vec<String>)> {
    let mut by: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in state.table::<Volumes>().in_order() {
        for value in values(row) {
            let keys = by.entry(value).or_default();
            if !keys.contains(&row.name) {
                keys.push(row.name.clone());
            }
        }
    }
    by.into_iter()
        .map(|(value, mut keys)| {
            keys.sort();
            (value, keys)
        })
        .collect()
}

/// The volumes' indexes as a walk of every row makes them, held against
/// the table's, and what the rows feed, counted the same way.
fn as_scanned(state: &State) -> Derived {
    let table = state.table::<Volumes>();
    assert_eq!(
        table.entries::<VolumeByLayer>(),
        scanned(state, |row| row
            .chain
            .iter()
            .map(|layer| layer.layer.clone())
            .collect()),
        "the volumes by layer"
    );
    assert_eq!(
        table.entries::<VolumeByHolder>(),
        scanned(state, |row| row.held.iter().cloned().collect()),
        "the volumes by holder"
    );
    let mut wanted = Derived::default();
    for row in table.in_order() {
        for layer in &row.chain {
            wanted.layers.add(LayerRef::Disk(layer.layer.clone()));
        }
    }
    wanted
}

#[test]
fn the_volumes_indexes_and_what_they_feed_are_what_their_rows_make_after_every_write() {
    fed_is_built_again::<Volumes>(3_000, volume, as_scanned);
}

/// A volume of two disks whose chain is long, past the length at which a
/// write tells its old and new values apart by a set, and names layers
/// again.
fn long_volume(dice: &mut Dice) -> proto::Volume {
    proto::Volume {
        name: String::from(NAMES[dice.roll(2) as usize]),
        chain: (0..dice.roll(40))
            .map(|_| proto::ChainLayer {
                layer: format!("l-{}", dice.roll(13)),
                is: i32::from(dice.roll(3) == 0),
            })
            .collect(),
        held: (dice.roll(2) == 0).then(|| String::from(WORKERS[dice.roll(3) as usize])),
        ..Default::default()
    }
}

#[test]
fn long_chains_written_again_move_only_what_changed_and_end_as_their_rows_make_them() {
    fed_is_built_again::<Volumes>(1_000, long_volume, as_scanned);
}

#[test]
fn a_chain_one_layer_longer_moves_that_layer_alone() {
    let mut state = State::default();
    let chain = |length: usize| {
        (0..length)
            .map(|at| proto::ChainLayer {
                layer: format!("l-{}", at % 7),
                is: 0,
            })
            .collect::<Vec<_>>()
    };
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from("d-a"),
        chain: chain(30),
        ..Default::default()
    });
    let Some(Ok(())) = state.update::<Volumes, _>(&String::from("d-a"), |volume| {
        volume.chain = chain(31);
    }) else {
        panic!("d-a");
    };
    let counts: Vec<u64> = (0..7)
        .map(|at| {
            state
                .derived()
                .layers()
                .count(&LayerRef::Disk(format!("l-{at}")))
        })
        .collect();
    assert_eq!(
        counts,
        [5, 5, 5, 4, 4, 4, 4],
        "31 layers named in turn over 7"
    );
    assert_eq!(as_scanned(&state), *state.derived());
}

#[test]
fn a_chain_that_names_a_layer_twice_counts_it_twice_and_is_found_once_under_it() {
    let mut state = State::default();
    let twice = proto::Volume {
        name: String::from("d1"),
        chain: ["l0", "l0", "l1"]
            .map(|layer| proto::ChainLayer {
                layer: String::from(layer),
                is: 0,
            })
            .to_vec(),
        ..Default::default()
    };
    let Ok(_) = state.put::<Volumes>(twice);
    assert_eq!(
        state
            .derived()
            .layers()
            .count(&LayerRef::Disk(String::from("l0"))),
        2
    );
    assert_eq!(
        state.table::<Volumes>().entries::<VolumeByLayer>(),
        [
            (String::from("l0"), vec![String::from("d1")]),
            (String::from("l1"), vec![String::from("d1")]),
        ]
    );
    state.delete::<Volumes>(&String::from("d1"));
    assert!(state.derived().layers().is_empty());
    assert!(
        state
            .table::<Volumes>()
            .entries::<VolumeByLayer>()
            .is_empty()
    );
}

fn layer(roll: &mut impl FnMut(u64) -> u64) -> proto::StoredLayer {
    use proto::stored_layer_name::Name;
    let named = |name: Name| Some(proto::StoredLayerName { name: Some(name) });
    let picked = String::from(LAYERS[roll(5) as usize]);
    proto::StoredLayer {
        layer: match roll(5) {
            0 => None,
            1 => Some(proto::StoredLayerName { name: None }),
            2 => named(Name::Disk(picked)),
            3 => named(Name::Memory(picked)),
            _ => named(Name::State(picked)),
        },
        whole: roll(2) == 0,
        here: (0..roll(3))
            .map(|_| String::from(WORKERS[roll(3) as usize]))
            .collect(),
    }
}

#[test]
fn the_stored_layers_feed_nothing_and_are_read_back_as_written_after_every_write() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let mut dice: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut roll = |sides: u64| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        dice % sides
    };
    for step in 0..3_000 {
        let made = layer(&mut roll);
        if roll(4) == 0 {
            state.delete::<Layers>(&LayerKey::of(made.layer.as_ref()));
        } else {
            let Ok(_) = state.put::<Layers>(made);
        }
        assert_eq!(*state.derived(), Derived::default(), "step {step}");
        let taken_in = State::decode(&state.encode()).expect("read");
        assert!(taken_in == state, "step {step}: read back as written");
    }
    assert!(!state.table::<Layers>().is_empty());
}

#[test]
fn a_layer_key_tells_every_name_apart_the_absent_one_and_the_one_of_no_kind_included() {
    use proto::stored_layer_name::Name;
    let named = |name: Name| proto::StoredLayerName { name: Some(name) };
    let keys = [
        LayerKey::of(None),
        LayerKey::named(&proto::StoredLayerName { name: None }),
        LayerKey::named(&named(Name::Disk(String::from("x")))),
        LayerKey::named(&named(Name::Memory(String::from("x")))),
        LayerKey::named(&named(Name::State(String::from("x")))),
    ];
    for (at, key) in keys.iter().enumerate() {
        for other in &keys[at + 1..] {
            assert_ne!(key, other);
        }
    }
}

/// A state as builds before may have kept it: a stored layer with no name at
/// all, one whose name is of no kind (a grant to such a layer was never
/// refused), and a disk's, in that order.
fn odd_layers() -> Vec<u8> {
    let mut whole = Vec::new();
    let number = proto::STATE_FIELDS
        .iter()
        .find(|(name, _)| *name == "layers")
        .map(|(_, number)| *number)
        .expect("the layers' field");
    for row in [
        proto::StoredLayer {
            layer: None,
            whole: true,
            here: Vec::new(),
        },
        proto::StoredLayer {
            layer: Some(proto::StoredLayerName { name: None }),
            whole: true,
            here: Vec::new(),
        },
        proto::StoredLayer {
            layer: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::Disk(String::from("l0"))),
            }),
            whole: false,
            here: vec![String::from("w1")],
        },
    ] {
        prost::encoding::message::encode(number, &row, &mut whole);
    }
    let rest = proto::State {
        rules: 5,
        ..Default::default()
    };
    assert!(
        proto::STATE_FIELDS
            .iter()
            .find(|(name, _)| *name == "rules")
            .is_some_and(|(_, rules)| *rules > number),
        "written in field order, as prost writes the state"
    );
    whole.extend(rest.encode_to_vec());
    whole
}

#[test]
fn a_state_with_a_layer_of_no_name_and_one_of_no_kind_is_taken_in_and_written_back_byte_for_byte() {
    let whole = odd_layers();
    let state = State::decode(&whole).expect("taken in, as every build before took it");
    assert_eq!(state.table::<Layers>().len(), 3);
    assert!(state.table::<Layers>().get(&LayerKey::Absent).is_some());
    assert!(state.table::<Layers>().get(&LayerKey::Unnamed).is_some());
    assert_eq!(state.encode(), whole);
}

#[test]
fn the_collection_forgets_a_layer_of_no_name_and_keeps_one_of_no_kind_as_before() {
    let mut state = State::decode(&odd_layers()).expect("read");
    let noop = proto::Change {
        change: Some(proto::change::Change::LeaderElected(Default::default())),
    };
    let noted = crate::apply::apply_noting(&mut state, noop);
    assert!(matches!(noted.outcome, crate::apply::Outcome::Done(_)));
    assert_eq!(noted.collected, crate::apply::Collected::Something);
    let left: Vec<LayerKey> = state
        .table::<Layers>()
        .in_order()
        .map(|row| LayerKey::of(row.layer.as_ref()))
        .collect();
    assert_eq!(
        left,
        [LayerKey::Unnamed, LayerKey::Disk(String::from("l0"))],
        "a layer of no name is forgotten; one of no kind is referred to, as it always was; a disk layer here stays"
    );
    let disk = state
        .table::<Layers>()
        .get(&LayerKey::Disk(String::from("l0")))
        .expect("kept");
    assert!(!disk.whole, "nothing refers to it: it is no longer whole");
    assert!(
        state
            .table::<Layers>()
            .get(&LayerKey::Unnamed)
            .is_some_and(|row| row.whole)
    );
}

#[test]
fn volumes_and_stored_layers_taken_in_whole_or_written_are_said_touched() {
    let mut state = State::decode(&odd_layers()).expect("read");
    let touched = state.take_touched();
    assert_eq!(touched.of::<Volumes>(), Some(&crate::state::Rows::Whole));
    assert_eq!(touched.of::<Layers>(), Some(&crate::state::Rows::Whole));
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from("d1"),
        ..Default::default()
    });
    state.delete::<Layers>(&LayerKey::Absent);
    let touched = state.take_touched();
    let kinds: Vec<&str> = touched.kinds().collect();
    assert!(
        kinds.contains(&"volumes") && kinds.contains(&"layers"),
        "{kinds:?}"
    );
    let Some(crate::state::Rows::Changed(volumes)) = touched.of::<Volumes>() else {
        panic!("the volume written: {touched:?}");
    };
    assert_eq!(volumes.keys().collect::<Vec<_>>(), [&String::from("d1")]);
    let Some(crate::state::Rows::Changed(layers)) = touched.of::<Layers>() else {
        panic!("the layer taken out: {touched:?}");
    };
    assert_eq!(layers.keys().collect::<Vec<_>>(), [&LayerKey::Absent]);
}

#[test]
fn a_state_listing_one_stored_layer_twice_is_refused_at_load_not_read_as_one() {
    let number = proto::STATE_FIELDS
        .iter()
        .find(|(name, _)| *name == "layers")
        .map(|(_, number)| *number)
        .expect("the layers' field");
    for twice in [
        None,
        Some(proto::StoredLayerName { name: None }),
        Some(proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::Memory(String::from("m"))),
        }),
    ] {
        let mut whole = Vec::new();
        for here in ["w1", "w2"] {
            let row = proto::StoredLayer {
                layer: twice.clone(),
                whole: false,
                here: vec![String::from(here)],
            };
            prost::encoding::message::encode(number, &row, &mut whole);
        }
        assert!(
            matches!(
                State::decode(&whole),
                Err(crate::state::Unreadable::Rows(
                    crate::state::Untaken::SameKey {
                        field: "layers",
                        ..
                    }
                ))
            ),
            "{twice:?} listed twice"
        );
    }
}
