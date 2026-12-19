//! A state a node takes in was settled by whichever build kept it, or by
//! none (a start written whole): the first change after it is settled and
//! collected by a whole walk, as the build before did at every change.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;
use crate::state::Images;

const DIGEST: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// A disk being made of an image of an old name that is not made, with no
/// place in the pool: settled, the image takes a fresh name. Kept whole and
/// taken in again, with what was touched taken as a node does at start.
fn taken_in_unsettled() -> State {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from("dimage-a"),
        chain: vec![
            chain_layer("imagea-1", Is::Frozen),
            chain_layer("dimage-a-live", Is::Live),
        ],
        ..Default::default()
    });
    let Ok(_) = state.put::<Images>(proto::ImageLayer {
        digest: String::from(DIGEST),
        generation: 1,
        layer: String::from("imagea-1"),
        maker: String::from("dimage-a"),
        ..Default::default()
    });
    let Ok(_) = state.put::<crate::state::Makings>(proto::Making {
        disk: String::from("dimage-a"),
        digest: String::from(DIGEST),
        ..Default::default()
    });
    let mut taken = State::decode(&state.encode()).expect("a state written out reads");
    drop(taken.take_touched());
    taken
}

fn join(state: &mut State) {
    let outcome = apply_to(
        state,
        proto::Change {
            change: Some(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(proto::Applies { from: 5, to: 5 }),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

#[test]
fn the_first_change_after_a_state_is_taken_in_settles_every_image_as_the_build_before_did() {
    let mut state = taken_in_unsettled();
    join(&mut state);
    let image = state
        .table::<Images>()
        .get(&String::from(DIGEST))
        .expect("the image")
        .clone();
    assert_ne!(
        image.layer, "imagea-1",
        "the stuck image takes a fresh name"
    );
    assert_eq!(image.generation, 2);
    assert_eq!(
        listed_volumes(&state)[0].chain[0].layer,
        image.layer,
        "its disk's chain names the fresh layer"
    );
    assert!(
        listed_layers(&state)
            .iter()
            .any(|known| known.layer == Some(disk_layer(&image.layer))),
        "the fresh layer is stored"
    );
}

#[test]
fn a_copy_of_a_state_not_yet_settled_is_settled_whole_too() {
    let state = taken_in_unsettled();
    let mut copy = state.clone();
    join(&mut copy);
    assert_ne!(
        copy.table::<Images>()
            .get(&String::from(DIGEST))
            .expect("the image")
            .layer,
        "imagea-1"
    );
}
