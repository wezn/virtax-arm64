//! Images, makings and reported stamps through the changes that write them:
//! after every change each index agrees with a scan, what the change touched
//! turns a copy of the rows before into the rows after, and a copy taken
//! before is left as it was; and where the order of the list decided which
//! row a change took, the first in blob order is still the one taken.

use std::collections::BTreeMap;

use super::derived::fed_is_built_again;
use crate::apply::Outcome;
use crate::proto;
use crate::proto::change::Change;
use crate::proto::reported::Reported;
use crate::state::table::{Has, Index};
use crate::state::{
    Derived, Held, ImageByLayer, Images, Kind, LayerKey, LayerRef, Layers, MakingByDigest, Makings,
    ReportedUpTo, Rows, State, Table, Touched, UnmadeImage, Volumes,
};
use std::collections::BTreeSet;

fn scanned<K: Kind, I: Index<K>>(table: &Table<K>) -> Vec<(I::Value, Vec<K::Key>)> {
    let mut by: BTreeMap<I::Value, Vec<K::Key>> = BTreeMap::new();
    for row in table.scan(..) {
        for value in I::values(row) {
            by.entry(value).or_default().push(K::key(row));
        }
    }
    for keys in by.values_mut() {
        keys.sort();
        keys.dedup();
    }
    by.into_iter().collect()
}

pub(super) fn agrees<K: Kind, I: Index<K>>(table: &Table<K>, what: &str)
where
    K::Indexes: Has<K, I>,
{
    assert_eq!(
        table.entries::<I>(),
        scanned::<K, I>(table),
        "{what}: index {} against a scan",
        I::NAME
    );
}

fn placed<K: Held>(state: &State) -> BTreeMap<u64, K::Row> {
    state
        .table::<K>()
        .placed()
        .map(|(at, row)| (at, row.clone()))
        .collect()
}

pub(super) fn follows<K: Held>(before: &State, after: &State, touched: &Touched, what: &str) {
    if crate::rules::fifth(after) {
        by_key::<K>(before, after, touched, what);
        return;
    }
    assert_eq!(
        touched.kinds().any(|kind| kind == K::FIELD),
        placed::<K>(before) != placed::<K>(after),
        "{what}: {} is listed as touched exactly when its rows or places changed",
        K::FIELD
    );
    let mut kept = placed::<K>(before);
    match touched.of::<K>() {
        None => {}
        Some(Rows::Whole) => panic!("{what}: a change never takes {} in whole", K::FIELD),
        Some(Rows::Changed(changed)) => {
            for wrote in changed.values() {
                if let Some(gone) = &wrote.before {
                    kept.remove(&gone.at);
                }
                if let Some(made) = &wrote.after {
                    kept.insert(made.at, made.row.clone());
                }
            }
        }
    }
    assert_eq!(
        kept,
        placed::<K>(after),
        "{what}: {} followed by what it touched",
        K::FIELD
    );
}

/// [`follows`] from the fifth rules, where the tables stand by key and keep
/// no place in blob order: the rows by key, followed by what was touched.
fn by_key<K: Held>(before: &State, after: &State, touched: &Touched, what: &str) {
    let rows = |state: &State| -> BTreeMap<K::Key, K::Row> {
        state
            .table::<K>()
            .in_order()
            .map(|row| (K::key(row), row.clone()))
            .collect()
    };
    assert_eq!(
        touched.kinds().any(|kind| kind == K::FIELD),
        rows(before) != rows(after),
        "{what}: {} is listed as touched exactly when its rows changed",
        K::FIELD
    );
    let mut kept = rows(before);
    match touched.of::<K>() {
        None => {}
        Some(Rows::Whole) => panic!("{what}: a change never takes {} in whole", K::FIELD),
        Some(Rows::Changed(changed)) => {
            for (key, wrote) in changed {
                match &wrote.after {
                    Some(made) => kept.insert(key.clone(), made.row.clone()),
                    None => kept.remove(key),
                };
            }
        }
    }
    assert_eq!(
        kept,
        rows(after),
        "{what}: {} followed by what it touched",
        K::FIELD
    );
}

/// The disk layers the pool's collection counts as referred to are the ones
/// a volume's chain or an image names, asked of every layer named or stored.
fn disk_layers_counted(state: &State, what: &str) {
    let mut named: BTreeSet<String> = state
        .table::<Volumes>()
        .in_order()
        .flat_map(|volume| volume.chain.iter().map(|layer| layer.layer.clone()))
        .collect();
    named.extend(
        state
            .table::<Images>()
            .in_order()
            .map(|image| image.layer.clone()),
    );
    let stored = state.table::<Layers>().in_order().filter_map(|stored| {
        match LayerKey::of(stored.layer.as_ref()) {
            LayerKey::Disk(name) => Some(name),
            _ => None,
        }
    });
    let asked: BTreeSet<String> = named.iter().cloned().chain(stored).collect();
    for layer in asked {
        assert_eq!(
            state.derived().refers_to_disk(&layer),
            named.contains(&layer),
            "{what}: the disk layer {layer} is counted as named exactly when a chain or an image names it"
        );
    }
}

fn applied(state: &mut State, change: Change, what: &str) -> Outcome {
    let _ = state.take_touched();
    let before = state.clone();
    let kept = before.encode();
    let noted = crate::apply::apply_noting(
        state,
        proto::Change {
            change: Some(change),
        },
    );
    agrees::<Images, ImageByLayer>(state.table::<Images>(), what);
    agrees::<Images, UnmadeImage>(state.table::<Images>(), what);
    agrees::<Makings, MakingByDigest>(state.table::<Makings>(), what);
    follows::<Images>(&before, state, &noted.touched, what);
    follows::<Makings>(&before, state, &noted.touched, what);
    follows::<ReportedUpTo>(&before, state, &noted.touched, what);
    disk_layers_counted(state, what);
    assert_eq!(
        before.encode(),
        kept,
        "{what}: a copy taken before is left as it was"
    );
    noted.outcome
}

fn xorshift(dice: &mut u64) -> u64 {
    *dice ^= *dice << 13;
    *dice ^= *dice >> 7;
    *dice ^= *dice << 17;
    *dice
}

fn digest(of: u64) -> String {
    format!("sha256:{}", format!("{of:x}").repeat(64))
}

fn from_image(disk: &str) -> Change {
    Change::DiskFromImage(proto::DiskFromImage {
        id: String::from(disk),
        image: String::from("alpine:3.20"),
        live: format!("{disk}-live"),
        ..Default::default()
    })
}

fn report(by: &str, sequence: u64, reported: Reported) -> Change {
    Change::Reported(proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        incarnation: u64::from(!by.is_empty()),
        sequence,
        made_of: None,
    })
}

fn resolved(disk: &str, digest: &str) -> Reported {
    Reported::Resolved(proto::reported::Resolved {
        disk: String::from(disk),
        digest: String::from(digest),
    })
}

/// A disk being made from the image of `digest`, which keeps that image
/// from being forgotten.
fn waits_for(state: &mut State, disk: &str, digest: &str) {
    let Ok(_) = state.put::<Makings>(proto::Making {
        architecture: None,
        disk: String::from(disk),
        from: Some(proto::making::From::Image(String::from("alpine:3.20"))),
        credentials: None,
        digest: String::from(digest),
    });
}

fn image(digest: &str, layer: &str) -> proto::ImageLayer {
    proto::ImageLayer {
        digest: String::from(digest),
        generation: 1,
        layer: String::from(layer),
        ..Default::default()
    }
}

/// Applies 3,000 generated changes that write images, makings and reported
/// stamps to `state`, each checked by [`applied`], and says how many of
/// them minted a layer's name.
fn churned(state: &mut State) -> usize {
    let mut dice = 0x9e37_79b9_7f4a_7c15u64;
    let mut sequence = [0u64; 2];
    let mut settled = 0;
    for step in 0..3_000 {
        let roll = xorshift(&mut dice);
        let disk = format!("d{}", roll % 12);
        let (by, at) = match roll / 12 % 3 {
            0 => ("", 0),
            worker => {
                let at = &mut sequence[usize::try_from(worker - 1).expect("small")];
                *at += u64::from(!(roll / 36).is_multiple_of(5));
                (
                    ["w1", "w2"][usize::try_from(worker - 1).expect("small")],
                    *at,
                )
            }
        };
        let change = match roll / 180 % 8 {
            0 | 1 => from_image(&disk),
            2 | 3 => report(by, at, resolved(&disk, &digest(roll / 1_440 % 3 + 1))),
            4 => report(
                by,
                at,
                Reported::Ready(proto::ReadyDisk {
                    disk,
                    size: 4096,
                    says: None,
                }),
            ),
            5 => report(
                by,
                at,
                Reported::Failed(proto::reported::Failed {
                    failed: disk,
                    why: String::from("gone"),
                }),
            ),
            6 => match state.table::<Images>().in_order().next() {
                Some(image) => report(
                    by,
                    at,
                    Reported::Unreadable(proto::reported::Unreadable {
                        layer: image.layer.clone(),
                        why: String::from("torn"),
                    }),
                ),
                None => from_image(&disk),
            },
            _ => Change::RemoveDisk(proto::RemoveDisk { disk }),
        };
        let names = state.image_names();
        applied(state, change, &format!("step {step}"));
        settled += usize::from(state.image_names() != names);
    }
    settled
}

#[test]
fn images_and_makings_through_every_change_that_writes_them_keep_their_indexes_touched_and_copies()
{
    let mut state = State::default();
    let settled = churned(&mut state);
    assert!(
        settled > 100,
        "only {settled} changes minted a layer's name"
    );
    assert!(state.table::<ReportedUpTo>().len() == 2);
}

/// From the fifth rules a settled state settles only the images a change
/// touched: through the same generated changes, every settle finds what a
/// walk of every image finds (the debug build checks it at every change).
#[test]
fn from_the_fifth_rules_a_settled_state_settles_what_a_walk_settles_through_generated_changes() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    state.mark_settled();
    let _ = state.take_touched();
    let settled = churned(&mut state);
    assert!(state.is_settled(), "the state stays settled");
    assert!(
        settled > 100,
        "only {settled} changes minted a layer's name"
    );
}

#[test]
fn the_next_maker_is_the_first_making_of_the_digest_in_blob_order_not_in_key_order() {
    let mut state = State::default();
    let alpine = digest(1);
    for disk in ["dz", "dm", "da"] {
        applied(&mut state, from_image(disk), disk);
    }
    for disk in ["dz", "da", "dm"] {
        applied(&mut state, report("", 0, resolved(disk, &alpine)), disk);
    }
    let maker = |state: &State| {
        state
            .table::<Images>()
            .get(&alpine)
            .map(|image| image.maker.clone())
    };
    assert_eq!(maker(&state), Some(String::from("dz")));
    applied(
        &mut state,
        Change::RemoveDisk(proto::RemoveDisk {
            disk: String::from("dz"),
        }),
        "the maker removed",
    );
    assert_eq!(
        maker(&state),
        Some(String::from("dm")),
        "dm was made before da, though da is the lower key"
    );
}

#[test]
fn the_image_of_a_layer_two_images_share_is_the_first_listed_not_the_lowest_digest() {
    let mut state = State::default();
    let Ok(_) = state.put::<crate::state::Volumes>(proto::Volume {
        name: String::from("d1"),
        chain: vec![proto::ChainLayer {
            layer: String::from("shared"),
            is: proto::chain_layer::Is::Frozen as i32,
        }],
        ..Default::default()
    });
    for (digest, layer) in [(digest(2), "shared"), (digest(1), "shared")] {
        let Ok(_) = state.put::<Images>(image(&digest, layer));
    }
    let outcome = applied(
        &mut state,
        report(
            "",
            0,
            Reported::Unreadable(proto::reported::Unreadable {
                layer: String::from("shared"),
                why: String::from("torn"),
            }),
        ),
        "unreadable",
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    let generation = |of: u64| {
        state
            .table::<Images>()
            .get(&digest(of))
            .map(|image| image.generation)
    };
    assert_eq!(
        generation(2),
        None,
        "the first listed is given up, renamed, and forgotten as nothing makes or names it"
    );
    assert_eq!(generation(1), Some(1), "the other is left as it was");
}

#[test]
fn settling_mints_names_in_blob_order_not_in_key_order() {
    let mut state = State::default();
    for (of, layer) in [(2, "old-b"), (1, "old-a")] {
        let Ok(_) = state.put::<Images>(proto::ImageLayer {
            made: true,
            ..image(&digest(of), layer)
        });
        waits_for(&mut state, layer, &digest(of));
    }
    let Ok(_) = state.put::<Images>(image(&digest(3), "unsettled"));
    waits_for(&mut state, "unsettled", &digest(3));
    applied(
        &mut state,
        Change::LeaderElected(proto::LeaderElected {
            node: String::from("ctl-0"),
        }),
        "settled",
    );
    let layer = |of: u64| {
        state
            .table::<Images>()
            .get(&digest(of))
            .map(|image| image.layer.clone())
    };
    assert_eq!(layer(2), Some(format!("image-{}-n1", "2".repeat(24))));
    assert_eq!(layer(1), Some(format!("image-{}-n2", "1".repeat(24))));
    let order: Vec<String> = state
        .table::<Images>()
        .in_order()
        .map(|image| image.digest.clone())
        .collect();
    assert_eq!(
        order,
        [digest(2), digest(1), digest(3)],
        "renamed in place, before the one left as it was"
    );
}

#[test]
fn a_refused_report_still_advances_its_worker_s_stamp() {
    let mut state = State::default();
    let Ok(_) = state.put::<crate::state::Machines>(proto::Placed {
        id: String::from("m1"),
        on: Some(String::from("w1")),
        ..Default::default()
    });
    let outcome = applied(
        &mut state,
        report(
            "w2",
            7,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: virtax_machine::proto::Phase::Running as i32,
                on: String::from("w2"),
            }),
        ),
        "refused",
    );
    let Outcome::Refused(refusal) = outcome else {
        panic!("another worker's report of the machine is refused: {outcome:?}");
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker");
    assert_eq!(state.table::<ReportedUpTo>().told("w2"), Some((1, 7)));
}

#[test]
fn a_worker_s_first_stamp_goes_last_and_a_later_one_stays_where_it_was() {
    let mut state = State::default();
    for (by, sequence) in [("w2", 1), ("w1", 1), ("w2", 2)] {
        applied(
            &mut state,
            report(by, sequence, Reported::Empty(String::from("nothing"))),
            by,
        );
    }
    let order: Vec<(String, u64)> = state
        .table::<ReportedUpTo>()
        .in_order()
        .map(|known| (known.node.clone(), known.sequence))
        .collect();
    assert_eq!(order, [(String::from("w2"), 2), (String::from("w1"), 1)]);
}

#[test]
fn what_the_images_feed_is_what_their_rows_make_after_every_write() {
    fed_is_built_again::<Images>(
        2_000,
        |dice| image(&digest(dice.roll(9) + 1), &format!("l{}", dice.roll(4))),
        |state| {
            let mut wanted = Derived::default();
            for row in state.table::<Images>().in_order() {
                wanted.layers.add(LayerRef::Disk(row.layer.clone()));
            }
            wanted
        },
    );
}

#[test]
fn a_new_making_or_image_goes_last_and_every_later_write_leaves_it_where_it_stands() {
    let mut state = State::default();
    for disk in ["dz", "da", "dm"] {
        applied(&mut state, from_image(disk), disk);
    }
    applied(&mut state, report("", 0, resolved("da", &digest(2))), "da");
    applied(&mut state, report("", 0, resolved("dz", &digest(1))), "dz");
    let makings = |state: &State| -> Vec<(String, String)> {
        state
            .table::<Makings>()
            .in_order()
            .map(|making| (making.disk.clone(), making.digest.clone()))
            .collect()
    };
    let images = |state: &State| -> Vec<(String, String, bool)> {
        state
            .table::<Images>()
            .in_order()
            .map(|image| (image.digest.clone(), image.maker.clone(), image.made))
            .collect()
    };
    assert_eq!(
        makings(&state),
        [
            (String::from("dz"), digest(1)),
            (String::from("da"), digest(2)),
            (String::from("dm"), String::new()),
        ],
        "made in that order, resolved where they stand"
    );
    assert_eq!(
        images(&state),
        [
            (digest(2), String::from("da"), false),
            (digest(1), String::from("dz"), false),
        ],
        "each image last when it was first resolved, though not in key order"
    );
    applied(&mut state, report("", 0, resolved("dm", &digest(2))), "dm");
    applied(
        &mut state,
        report(
            "",
            0,
            Reported::Ready(proto::ReadyDisk {
                disk: String::from("da"),
                size: 4096,
                says: None,
            }),
        ),
        "da made",
    );
    assert_eq!(
        images(&state),
        [
            (digest(2), String::new(), true),
            (digest(1), String::from("dz"), false),
        ],
        "the image made in place"
    );
    assert_eq!(
        makings(&state),
        [(String::from("dz"), digest(1))],
        "da and the disk waiting on its image are made"
    );
}

#[test]
fn looking_for_images_nothing_makes_reads_the_images_not_made_alone_however_many_are_made() {
    let cost = |made: u64| {
        let mut state = State::default();
        for at in 0..made {
            let Ok(_) = state.put::<Images>(proto::ImageLayer {
                made: true,
                ..image(&format!("sha256:{at:064x}"), &format!("l{at}"))
            });
        }
        let Ok(_) = state.put::<Images>(image(&digest(15), "unmade"));
        waits_for(&mut state, "d1", &digest(15));
        crate::state::cost_of(|| crate::apply::images::forget_unmade(&mut state))
    };
    let (few, many) = (cost(1_000), cost(100_000));
    assert_eq!(
        few, many,
        "the same reads with a hundred times the images made"
    );
    assert!(few.fits(4, 0), "{few:?}: no walk of the images");
}

#[test]
fn settling_after_a_change_reads_the_images_it_touched_alone_however_many_there_are() {
    let cost = |settled: u64| {
        let mut state = State::from(proto::State {
            rules: 5,
            ..Default::default()
        });
        for at in 0..settled {
            let Ok(_) = state.put::<Images>(image(&format!("sha256:{at:064x}"), &format!("l{at}")));
        }
        let _ = state.take_touched();
        state.mark_settled();
        let Ok(_) = state.put::<Images>(proto::ImageLayer {
            made: true,
            ..image(&digest(15), "idle")
        });
        crate::state::cost_of(|| crate::apply::images::settle(&mut state))
    };
    let (few, many) = (cost(1_000), cost(100_000));
    assert_eq!(
        few, many,
        "the same reads with a hundred times the images settled"
    );
    assert!(few.fits(8, 0), "{few:?}: no walk of the images");
}

#[test]
fn from_the_fifth_rules_settling_mints_names_in_the_order_of_the_digests() {
    let mut state = State::default();
    for (of, layer) in [(2, "old-b"), (1, "old-a")] {
        let Ok(_) = state.put::<Images>(proto::ImageLayer {
            made: true,
            ..image(&digest(of), layer)
        });
        waits_for(&mut state, layer, &digest(of));
    }
    crate::rules::fifth::raised(&mut state);
    applied(
        &mut state,
        Change::LeaderElected(proto::LeaderElected {
            node: String::from("ctl-0"),
        }),
        "settled at the fifth rules",
    );
    let layer = |of: u64| {
        state
            .table::<Images>()
            .get(&digest(of))
            .map(|image| image.layer.clone())
    };
    assert_eq!(layer(1), Some(format!("image-{}-n1", "1".repeat(24))));
    assert_eq!(layer(2), Some(format!("image-{}-n2", "2".repeat(24))));
}

/// vf-p8's start: an image of an old name that was never made, whose one
/// volume waits to be made from it and holds no place: stuck, to be given
/// a fresh name with its volume moved to it at the next settle.
fn stuck_start(rules: u32) -> State {
    stuck(State::from(proto::State {
        rules,
        ..Default::default()
    }))
}

/// [`stuck_start`]'s image, volume and making, put into `state`.
fn stuck(mut state: State) -> State {
    let Ok(_) = state.put::<Images>(image(&digest(7), "alpine-3"));
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from("d1"),
        chain: vec![proto::ChainLayer {
            layer: String::from("alpine-3"),
            is: proto::chain_layer::Is::Frozen as i32,
        }],
        ..Default::default()
    });
    waits_for(&mut state, "d1", &digest(7));
    state
}

fn renamed(state: &State) -> bool {
    let layer = state
        .table::<Images>()
        .get(&digest(7))
        .map(|image| image.layer.clone())
        .unwrap_or_default();
    layer != "alpine-3"
        && state
            .table::<Volumes>()
            .get(&String::from("d1"))
            .is_some_and(|volume| volume.chain.iter().any(|known| known.layer == layer))
}

fn join() -> proto::Change {
    proto::Change {
        change: Some(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::proto::Applies { from: 1, to: 5 }),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    }
}

/// A node that takes in a state never settled (as it starts, its
/// writes taken as it starts to apply) settles it whole at its first
/// change, from the fifth rules too, whatever that change writes.
#[test]
fn a_state_taken_in_is_settled_whole_at_its_first_change_from_the_fifth_rules() {
    let start = stuck_start(5);
    let mut state = State::decode(&start.encode()).expect("it reads back");
    let _ = state.take_touched();
    let _ = crate::apply::apply_noting(&mut state, join());
    assert!(renamed(&state), "the stuck image is given a fresh name");
    assert!(state.is_settled());
}

/// A node's own view, applied to a copy of a state taken in and never
/// settled, settles it whole as the agreed state does.
#[test]
fn a_node_s_own_view_of_a_state_never_settled_settles_it_whole() {
    let start = stuck_start(5);
    let mut agreed = State::decode(&start.encode()).expect("it reads back");
    let _ = agreed.take_touched();
    let mut own = agreed.clone();
    let _ = crate::apply::apply_own(&mut own, join(), "w1");
    assert!(
        renamed(&own),
        "the stuck image is given a fresh name in the view"
    );
}

/// From the fifth rules a settled state whose old-named image is kept from
/// being stuck only by a place held for its layer: the worker gives the
/// place back, a change that writes no image, volume or making, and the
/// settle that follows finds the image through the place written (the
/// debug build checks it against a walk of every image).
#[test]
fn from_the_fifth_rules_a_place_given_back_for_an_old_image_s_layer_settles_it() {
    let layer = proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(
            "alpine-3",
        ))),
    };
    let mut state = stuck(State::from_ordered(
        proto::State {
            rules: 5,
            ..Default::default()
        },
        [proto::Segment {
            on: String::from("pool-a"),
            at: 0,
            r#use: Some(proto::segment::Use::Held(proto::segment::Held {
                by: String::from("w1"),
                layer: Some(layer.clone()),
                ..Default::default()
            })),
        }],
    ));
    state.mark_settled();
    let _ = state.take_touched();
    applied(
        &mut state,
        Change::LeaderElected(proto::LeaderElected {
            node: String::from("ctl-0"),
        }),
        "held for its layer",
    );
    assert!(!renamed(&state), "a place held for its layer keeps it");
    let outcome = applied(
        &mut state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::GivenBack(proto::reported::GivenBack {
                runs: Vec::new(),
                layer: Some(layer),
                segments: vec![proto::SegmentAt {
                    on: String::from("pool-a"),
                    at: 0,
                }],
                node: String::from("w1"),
            })),
            ..Default::default()
        }),
        "given back",
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    assert!(renamed(&state), "the stuck image is given a fresh name");
}
