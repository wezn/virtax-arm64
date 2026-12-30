use super::super::*;
use crate::state::{Images, Layers};
use prost::Message;
use proto::stored_layer_name::Name;

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: Outcome) -> Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(_) => panic!("applied"),
    }
}

fn report(state: &mut State, reported: Reported) -> Outcome {
    apply_to(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    )
}

fn holds_nothing(state: &mut State, layer: &str) -> Outcome {
    report(state, Reported::HoldsNothing(String::from(layer)))
}

/// Worker w1, which applies up to the tenth rules, and disks d1 and d2,
/// each over its own base, and d3's volume over d1's base too.
fn cluster(rules: u32) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    done::<proto::Member>(apply_to(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 1, to: 10 }),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    done::<proto::Noted>(apply_to(
        &mut state,
        change(Change::Health(proto::FoundHealth {
            node: String::from("w1"),
            found: proto::Found::Alive as i32,
        })),
    ));
    done::<proto::Noted>(apply_to(
        &mut state,
        change(Change::Built(proto::Built {
            node: String::from("w1"),
            build: String::from("b1"),
            applies: Some(proto::Applies { from: 1, to: 10 }),
            size: None,
            of_itself: false,
        })),
    ));
    for id in ["d1", "d2"] {
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from(id),
                size: 1 << 30,
                live: format!("{id}-live"),
                base: format!("{id}-base"),
                ..Default::default()
            })),
        ));
        done::<model::Disk>(report(
            &mut state,
            Reported::Ready(proto::ReadyDisk {
                layer: String::new(),
                disk: String::from(id),
                size: 0,
                says: None,
            }),
        ));
    }
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from("d3"),
        size: 1 << 30,
        chain: vec![
            chain_layer("d1-base", Is::Frozen),
            chain_layer("d3-live", Is::Live),
        ],
        ..Default::default()
    });
    state
}

fn layers(state: &State, volume: &str) -> Vec<(String, bool)> {
    crate::apply::volume(state, volume)
        .map(|volume| {
            volume
                .chain
                .iter()
                .map(|layer| (layer.layer.clone(), layer.is() == Is::Frozen))
                .collect()
        })
        .unwrap_or_default()
}

fn frozen(layer: &str) -> (String, bool) {
    (String::from(layer), true)
}

fn live(layer: &str) -> (String, bool) {
    (String::from(layer), false)
}

fn whole(state: &mut State, layer: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Whole(proto::StoredLayerName {
            name: Some(Name::Disk(String::from(layer))),
        }),
    ));
}

/// The word that `layer`, frozen, was never written to, which makes it
/// whole with no place in the pool.
fn never_written(state: &mut State, layer: &str) {
    done::<proto::Noted>(report(state, Reported::Empty(String::from(layer))));
}

fn grant(state: &mut State, at: u64, layer: &str) {
    done::<proto::Noted>(report(
        state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(Name::Disk(String::from(layer))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
}

#[test]
fn the_chains_are_as_the_tests_start_them() {
    let state = cluster(10);
    assert_eq!(layers(&state, "d1"), [frozen("d1-base"), live("d1-live")]);
    assert_eq!(layers(&state, "d3"), [frozen("d1-base"), live("d3-live")]);
    assert_eq!(layers(&state, "d2"), [frozen("d2-base"), live("d2-live")]);
}

#[test]
fn from_the_tenth_rules_a_layer_said_to_hold_nothing_leaves_every_chain_and_nothing_else() {
    let mut state = cluster(10);
    grant(&mut state, 3, "d1-base");
    whole(&mut state, "d1-base");
    let stored = state.table::<Layers>().clone();
    done::<proto::Noted>(holds_nothing(&mut state, "d1-base"));
    assert_eq!(layers(&state, "d1"), [live("d1-live")]);
    assert_eq!(layers(&state, "d3"), [live("d3-live")]);
    assert_eq!(layers(&state, "d2"), [frozen("d2-base"), live("d2-live")]);
    assert!(
        state.table::<Layers>() == &stored,
        "no layer is freed or changed by it"
    );
    assert!(
        pool::has_segments(&state, &disk_layer("d1-base")),
        "its place in the pool is given back only as any layer's is"
    );
    never_written(&mut state, "d2-base");
    done::<proto::Noted>(holds_nothing(&mut state, "d2-base"));
    assert_eq!(
        layers(&state, "d2"),
        [live("d2-live")],
        "a chain may be left with no frozen layer"
    );
    let before = state.encode();
    done::<proto::Noted>(holds_nothing(&mut state, "d2-base"));
    assert_eq!(state.encode(), before, "said again, it changes nothing");
}

#[test]
fn a_live_layer_is_never_said_to_hold_nothing() {
    let mut state = cluster(10);
    let before = state.encode();
    let refusal = refused(holds_nothing(&mut state, "d2-live"));
    assert_eq!(
        refusal,
        malformed("a layer that no volume has as its live layer")
    );
    assert_eq!(state.encode(), before);
}

#[test]
fn a_layer_an_image_names_stays_in_its_chains() {
    let mut state = cluster(10);
    let Ok(_) = state.put::<Images>(proto::ImageLayer {
        digest: format!("sha256:{}", "a".repeat(64)),
        generation: 1,
        layer: String::from("d2-base"),
        ..Default::default()
    });
    never_written(&mut state, "d2-base");
    done::<proto::Noted>(holds_nothing(&mut state, "d2-base"));
    assert_eq!(layers(&state, "d2"), [frozen("d2-base"), live("d2-live")]);
}

#[test]
fn a_layer_the_record_does_not_have_whole_is_refused_and_changes_nothing() {
    let mut state = cluster(10);
    grant(&mut state, 3, "d1-base");
    let before = state.encode();
    for layer in ["d1-base", "d2-base"] {
        let refusal = refused(holds_nothing(&mut state, layer));
        assert_eq!(
            refusal,
            malformed(
                "a layer the record has whole: a storage server tells it whole before it says it holds nothing"
            ),
            "{layer}"
        );
        assert_eq!(state.encode(), before, "{layer}");
    }
}

#[test]
fn a_layer_no_chain_names_changes_nothing() {
    let mut state = cluster(10);
    let before = state.encode();
    done::<proto::Noted>(holds_nothing(&mut state, "never-heard-of"));
    assert_eq!(state.encode(), before);
}

#[test]
fn below_the_tenth_rules_a_layer_said_to_hold_nothing_is_refused_as_before() {
    let mut state = cluster(9);
    let before = state.encode();
    let refusal = refused(holds_nothing(&mut state, "d1-base"));
    assert_eq!(refusal, malformed("what was reported"));
    assert_eq!(state.encode(), before);
}

fn raised(state: &mut State) {
    done::<proto::Noted>(apply_to(
        state,
        change(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 10,
            judged: Vec::new(),
        })),
    ));
}

#[test]
fn at_the_raise_to_the_tenth_rules_the_layers_never_written_leave_every_chain() {
    let mut state = cluster(9);
    never_written(&mut state, "d1-base");
    grant(&mut state, 0, "d2-base");
    whole(&mut state, "d2-base");
    raised(&mut state);
    assert_eq!(crate::rules_of(&state), 10);
    assert_eq!(
        layers(&state, "d1"),
        [live("d1-live")],
        "whole with no place in the pool: never written"
    );
    assert_eq!(layers(&state, "d3"), [live("d3-live")]);
    assert_eq!(
        layers(&state, "d2"),
        [frozen("d2-base"), live("d2-live")],
        "a layer with a place in the pool waits for a server to say it holds nothing"
    );
}

#[test]
fn at_the_raise_an_image_s_layer_never_written_stays() {
    let mut state = cluster(9);
    never_written(&mut state, "d2-base");
    let Ok(_) = state.put::<Images>(proto::ImageLayer {
        digest: format!("sha256:{}", "a".repeat(64)),
        generation: 1,
        layer: String::from("d2-base"),
        ..Default::default()
    });
    raised(&mut state);
    assert_eq!(layers(&state, "d2"), [frozen("d2-base"), live("d2-live")]);
}

#[test]
fn a_raise_that_does_not_cross_into_the_tenth_rules_takes_nothing_out() {
    let mut state = cluster(8);
    never_written(&mut state, "d1-base");
    done::<proto::Noted>(apply_to(
        &mut state,
        change(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 9,
            judged: Vec::new(),
        })),
    ));
    assert_eq!(layers(&state, "d1"), [frozen("d1-base"), live("d1-live")]);
}
