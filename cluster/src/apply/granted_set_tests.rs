#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn layer(name: &str) -> proto::StoredLayerName {
    disk_layer(name)
}

fn place(at: u64) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: None,
    }
}

fn granted(to: &str, places: &[u64]) -> proto::Change {
    let mut places = places.iter().map(|at| place(*at));
    change(Change::Reported(proto::Reported {
        reported: Some(Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: places.next(),
            to: Some(layer(to)),
            by: String::from("w1"),
            also: places.collect(),
        })),
        ..Default::default()
    }))
}

/// A worker, a volume whose chain names the layers `live` and `other`, and
/// the places `taken` held for `other`.
fn state(taken: &[u64]) -> State {
    let mut state = State::default();
    let joined = apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    );
    assert!(matches!(joined, Outcome::Done(_)), "{joined:?}");
    assert!(
        state
            .put::<crate::state::Volumes>(proto::Volume {
                name: String::from("v"),
                chain: ["other", "live"]
                    .into_iter()
                    .map(|name| proto::ChainLayer {
                        layer: String::from(name),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .is_ok_and(|before| before.is_none())
    );
    if !taken.is_empty() {
        let held = apply(&mut state, granted("other", taken));
        assert!(matches!(held, Outcome::Done(_)), "{held:?}");
    }
    state
}

#[test]
fn a_set_of_free_places_is_agreed_as_its_grants_one_by_one_and_any_other_set_changes_nothing() {
    let (mut agreed, mut refused) = (0, 0);
    for taken in [&[][..], &[2], &[0, 5]] {
        let start = state(taken);
        for set in [
            &[0][..],
            &[1, 2],
            &[1, 3, 4],
            &[4, 3, 1, 6],
            &[1, 1],
            &[3, 5],
            &[6, 7, 0],
        ] {
            let mut whole = start.clone();
            let outcome = apply(&mut whole, granted("live", set));
            let free = set.iter().all(|at| !taken.contains(at))
                && set
                    .iter()
                    .enumerate()
                    .all(|(index, at)| !set[..index].contains(at));
            if free {
                let mut one_by_one = start.clone();
                for at in set {
                    let single = apply(&mut one_by_one, granted("live", &[*at]));
                    assert_eq!(single, outcome, "{set:?} after {taken:?}");
                }
                assert!(one_by_one == whole, "{set:?} after {taken:?}");
                agreed += 1;
            } else {
                assert!(
                    matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.SegmentTaken"),
                    "{set:?} after {taken:?}: {outcome:?}"
                );
                assert!(whole == start, "a refused set changes nothing");
                refused += 1;
            }
        }
    }
    assert!(
        agreed > 5 && refused > 3,
        "{agreed} agreed, {refused} refused"
    );
}

#[test]
fn a_single_grant_is_what_it_was() {
    let mut state = state(&[]);
    let outcome = apply(&mut state, granted("live", &[3]));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    let held: Vec<u64> = state
        .segments()
        .iter()
        .filter(|segment| matches!(&segment.r#use, Some(proto::segment::Use::Held(held)) if held.by == "w1"))
        .map(|segment| segment.at)
        .collect();
    assert_eq!(held, [3]);
}
