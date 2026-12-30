use prost::Message;
use virtax_cluster::apply::{Answer, Outcome};
use virtax_cluster::proto as cluster;

use super::each_outcome;

#[test]
fn a_batch_s_answer_is_told_back_to_each_report_in_its_order() {
    use cluster::report_outcomes::{Answered, Outcome as Told, Refused, outcome::Outcome as One};
    let told = cluster::ReportOutcomes {
        outcomes: vec![
            Told {
                outcome: Some(One::Answered(Answered {
                    type_name: String::from("virtax.cluster.Noted"),
                    bytes: Vec::new(),
                })),
            },
            Told {
                outcome: Some(One::Refused(Refused {
                    code: 9,
                    reason: String::from("the segment is not free"),
                    detail_type: String::from("virtax.cluster.SegmentTaken"),
                    detail: Vec::new(),
                })),
            },
        ],
    };
    let answer = Outcome::Done(Answer {
        type_name: String::from("virtax.cluster.ReportOutcomes"),
        bytes: told.encode_to_vec(),
    });
    let each = each_outcome(Some(&answer), 2);
    assert!(matches!(each[0], Some(Outcome::Done(_))));
    match &each[1] {
        Some(Outcome::Refused(refusal)) => {
            assert_eq!(refusal.detail_type, "virtax.cluster.SegmentTaken")
        }
        other => panic!("the second report was refused: {other:?}"),
    }
}

#[test]
fn a_batch_answered_otherwise_tells_each_report_the_same() {
    let each = each_outcome(None, 3);
    assert_eq!(each.len(), 3);
    assert!(each.iter().all(Option::is_none));
}

fn grant_of(to: &str, at: u64) -> super::Queued {
    let reported = cluster::Reported {
        reported: Some(cluster::reported::Reported::Granted(
            cluster::reported::Granted {
                runs: Vec::new(),
                granted: Some(cluster::Segment {
                    on: String::from("pool"),
                    at,
                    r#use: None,
                }),
                to: Some(cluster::StoredLayerName {
                    name: Some(cluster::stored_layer_name::Name::Disk(String::from(to))),
                }),
                by: String::from("worker-0"),
                also: Vec::new(),
            },
        )),
        ..Default::default()
    };
    super::Queued {
        registered: vec![cluster::Change {
            change: Some(cluster::change::Change::Reported(reported.clone())),
        }],
        reported,
        done: None,
        trace: None,
    }
}

fn whole(to: &str) -> super::Queued {
    super::Queued {
        reported: cluster::Reported {
            reported: Some(cluster::reported::Reported::Whole(
                cluster::StoredLayerName {
                    name: Some(cluster::stored_layer_name::Name::Disk(String::from(to))),
                },
            )),
            ..Default::default()
        },
        registered: Vec::new(),
        done: None,
        trace: None,
    }
}

fn shown(pending: &std::collections::VecDeque<super::Queued>) -> Vec<String> {
    pending
        .iter()
        .map(|queued| match &queued.reported.reported {
            Some(cluster::reported::Reported::Granted(granted)) => {
                let Some(cluster::stored_layer_name::Name::Disk(to)) =
                    granted.to.as_ref().and_then(|to| to.name.as_ref())
                else {
                    panic!("a disk layer")
                };
                let places: Vec<String> = granted
                    .granted
                    .iter()
                    .chain(&granted.also)
                    .map(|place| place.at.to_string())
                    .collect();
                format!("{to}:{}", places.join(","))
            }
            Some(cluster::reported::Reported::Whole(_)) => String::from("whole"),
            other => format!("{other:?}"),
        })
        .collect()
}

#[test]
fn grants_waiting_for_one_layer_go_as_one_set_and_nothing_is_moved_past_another_kind_of_report() {
    let mut pending = std::collections::VecDeque::new();
    for queued in [
        grant_of("a", 1),
        grant_of("b", 2),
        grant_of("a", 3),
        grant_of("b", 4),
        whole("a"),
        grant_of("a", 5),
        grant_of("b", 6),
        grant_of("a", 7),
    ] {
        super::enqueue(&mut pending, queued);
    }
    assert_eq!(shown(&pending), ["a:1,3", "b:2,4", "whole", "a:5,7", "b:6"]);
    assert_eq!(
        pending[0].registered.len(),
        2,
        "each grant of the set stays registered"
    );
}

#[test]
fn a_set_holds_at_most_its_share_and_a_grant_someone_waits_for_goes_alone() {
    let mut pending = std::collections::VecDeque::new();
    for at in 0..u64::try_from(super::SET).unwrap() + 1 {
        super::enqueue(&mut pending, grant_of("a", at));
    }
    assert_eq!(pending.len(), 2);
    let (done, _decided) = tokio::sync::oneshot::channel();
    let waited = super::Queued {
        done: Some(done),
        ..grant_of("a", 1000)
    };
    super::enqueue(&mut pending, waited);
    assert_eq!(pending.len(), 3);
}

#[test]
fn a_refused_set_goes_again_as_the_grants_it_was_made_of() {
    let mut pending = std::collections::VecDeque::new();
    let singles: Vec<cluster::Reported> = [1, 2, 3]
        .map(|at| grant_of("a", at).reported)
        .into_iter()
        .collect();
    for at in [1, 2, 3] {
        super::enqueue(&mut pending, grant_of("a", at));
    }
    let set = pending.pop_front().unwrap();
    let again = super::split(set);
    assert_eq!(
        again
            .iter()
            .map(|queued| queued.reported.clone())
            .collect::<Vec<_>>(),
        singles
    );
    assert!(again.iter().all(|queued| queued.registered.len() == 1));
}

fn waiting_of(machine: &str, why: &str) -> super::Queued {
    let reported = cluster::Reported {
        reported: Some(cluster::reported::Reported::Waiting(
            cluster::reported::Waiting {
                machine: String::from(machine),
                why: Some(String::from(why)),
            },
        )),
        ..Default::default()
    };
    super::Queued {
        registered: vec![cluster::Change {
            change: Some(cluster::change::Change::Reported(reported.clone())),
        }],
        reported,
        done: None,
        trace: None,
    }
}

#[test]
fn a_newer_reason_takes_an_older_one_s_place_and_grants_still_join_their_layer_s_set() {
    let forgotten = std::cell::Cell::new(0);
    let mut pending = std::collections::VecDeque::new();
    for queued in [
        grant_of("a", 1),
        waiting_of("m1", "first"),
        grant_of("a", 2),
        waiting_of("m1", "latest"),
        grant_of("a", 3),
    ] {
        super::coalesce(&mut pending, queued, &|_| {
            forgotten.set(forgotten.get() + 1)
        });
    }
    let shown: Vec<String> = pending
        .iter()
        .map(|queued| match &queued.reported.reported {
            Some(cluster::reported::Reported::Waiting(waiting)) => {
                format!("waiting:{}", waiting.why.clone().unwrap_or_default())
            }
            _ => shown(&std::collections::VecDeque::from([super::Queued {
                reported: queued.reported.clone(),
                registered: Vec::new(),
                done: None,
                trace: None,
            }]))
            .remove(0),
        })
        .collect();
    assert_eq!(shown, ["a:1", "waiting:latest", "a:2,3"]);
    assert_eq!(forgotten.get(), 1, "the older reason is forgotten");
}

/// Below the fourteenth rules the cluster refuses what the worker a machine
/// arrives from says of why it waits (NotItsWorker), and that refusal is that
/// report's alone: the others of its change are taken, and each is told its
/// own outcome, as no refusal of one report drops another.
#[test]
fn a_waiting_line_refused_below_the_fourteenth_rules_drops_nothing_else_of_its_change() {
    let mut agreed = virtax_cluster::state::State::default();
    virtax_cluster::rules::fifth::raised(&mut agreed);
    let _ = agreed.take_touched();
    let mut agreed = agreed.with_rules(13);
    for (id, on, arriving) in [("m-arriving", "w2", Some("w1")), ("m-here", "w1", None)] {
        let mut placed = cluster::Placed {
            id: id.into(),
            on: Some(on.into()),
            arriving: arriving.map(|from| cluster::Arriving { from: from.into() }),
            ..Default::default()
        };
        placed.set_wanted(virtax_machine::proto::Phase::Running);
        placed.set_phase(virtax_machine::proto::Phase::Running);
        crate::machines_held::put(&mut agreed, placed);
    }
    let waits = |machine: &str, sequence: u64| cluster::Reported {
        reported: Some(cluster::reported::Reported::Waiting(
            cluster::reported::Waiting {
                machine: machine.into(),
                why: Some(format!("{machine} waits")),
            },
        )),
        by: String::from("w1"),
        incarnation: 1,
        sequence,
        made_of: None,
    };
    let outcome = virtax_cluster::apply::apply_to(
        &mut agreed,
        cluster::Change {
            change: Some(cluster::change::Change::ReportedMany(
                cluster::ReportedMany {
                    reports: vec![waits("m-arriving", 1), waits("m-here", 2)],
                },
            )),
        },
    );
    let each = each_outcome(Some(&outcome), 2);
    match &each[0] {
        Some(Outcome::Refused(refusal)) => {
            assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker")
        }
        other => panic!("the arriving machine's line is refused below 14: {other:?}"),
    }
    assert!(
        matches!(each[1], Some(Outcome::Done(_))),
        "the other report of the change is taken: {:?}",
        each[1]
    );
    let waiting = |id: &str| {
        agreed
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(id))
            .and_then(|placed| placed.waiting.clone())
    };
    assert_eq!(waiting("m-arriving"), None);
    assert_eq!(waiting("m-here").as_deref(), Some("m-here waits"));
}
