use virtax_cluster::proto::range::Held;
use virtax_cluster::proto::{Control, Ingress, Learner, Member, Range, Worker, learner};

use crate::failure::Applies;
use crate::holders::{LET_GO, holders_no_member, judged, raises_into};

fn ingress(name: &str) -> Member {
    Member {
        node: Some(Learner {
            kind: Some(learner::Kind::Ingress(Ingress {
                name: name.to_owned(),
                at: "10.0.0.20".to_owned(),
            })),
        }),
        ..Default::default()
    }
}

fn worker(name: &str) -> Member {
    Member {
        node: Some(Learner {
            kind: Some(learner::Kind::Worker(Worker {
                name: name.to_owned(),
                at: "10.0.0.30".to_owned(),
            })),
        }),
        ..Default::default()
    }
}

fn control(name: &str) -> Control {
    Control {
        name: name.to_owned(),
        ..Default::default()
    }
}

fn range(name: &str, held: &[(&str, &str)]) -> Range {
    Range {
        name: name.to_owned(),
        held: held
            .iter()
            .map(|(address, by)| Held {
                address: (*address).to_owned(),
                by: (*by).to_owned(),
            })
            .collect(),
        ..Default::default()
    }
}

/// A cluster whose public range has addresses held by a member, a control
/// node, a node that left (ingress-7) and one that never joined (edge-2),
/// and whose hosts range has one more of ingress-7's.
fn cluster() -> (Vec<Range>, Vec<Member>, Vec<Control>) {
    (
        vec![
            range(
                "public",
                &[
                    ("203.0.113.5", "ingress-0"),
                    ("203.0.113.6", "ctl-0"),
                    ("203.0.113.9", "ingress-7"),
                    ("203.0.113.12", "edge-2"),
                ],
            ),
            range("web", &[("198.51.100.4", "ingress-7")]),
            range("empty", &[]),
        ],
        vec![ingress("ingress-0"), worker("worker-0")],
        vec![control("ctl-0")],
    )
}

fn applies(to: u32) -> Option<Applies> {
    Some(Applies { from: 5, to })
}

#[test]
fn only_a_release_that_raises_a_cluster_into_rules_14_is_checked() {
    assert!(raises_into(applies(14), Some(13)));
    assert!(raises_into(applies(15), Some(12)));
    assert!(!raises_into(applies(13), Some(13)), "a release of rules 13");
    assert!(
        !raises_into(applies(14), Some(14)),
        "a cluster already on 14"
    );
    assert!(!raises_into(applies(14), None), "no running cluster asked");
    assert!(!raises_into(None, Some(13)), "a release that says no rules");
}

#[test]
fn every_holder_that_is_no_member_is_named_with_all_it_holds_and_no_one_else() {
    let (ranges, members, controls) = cluster();
    let holders = holders_no_member(&ranges, &members, &controls);
    assert_eq!(
        holders.into_iter().collect::<Vec<_>>(),
        [
            (String::from("edge-2"), vec![String::from("203.0.113.12")]),
            (
                String::from("ingress-7"),
                vec![String::from("203.0.113.9"), String::from("198.51.100.4")]
            ),
        ],
        "members, control nodes and nodes that hold nothing are never named"
    );
    assert!(holders_no_member(&[], &members, &controls).is_empty());
}

#[test]
fn a_holder_not_let_go_stops_the_run_naming_it_and_what_to_do() {
    let (ranges, members, controls) = cluster();
    let holders = holders_no_member(&ranges, &members, &controls);
    let refused = format!(
        "{:#}",
        judged(&holders, &[String::from("edge-2")], "0.1.26").expect_err("ingress-7 is not let go")
    );
    assert_eq!(
        refused,
        format!(
            "preflight refused the rollout before any node was changed:\n  ingress-7, which holds 203.0.113.9 and 198.51.100.4 and is not a member: join it first, or give --{LET_GO} ingress-7 to have its addresses held by none from rules 14\n  From rules 14, which 0.1.26 raises the cluster to, only a member or a control node holds an address. The leader does not raise while such a node is still heard from, and at the raise what such a node held is held by none."
        )
    );
    let both = format!(
        "{:#}",
        judged(&holders, &[], "0.1.26").expect_err("neither is let go")
    );
    assert!(
        both.contains("\n  edge-2, which holds 203.0.113.12 and is not a member")
            && both.contains("\n  ingress-7, which holds 203.0.113.9 and 198.51.100.4"),
        "{both}"
    );
}

#[test]
fn every_holder_let_go_goes_on_saying_each() {
    let (ranges, members, controls) = cluster();
    let holders = holders_no_member(&ranges, &members, &controls);
    let said = judged(
        &holders,
        &[String::from("ingress-7"), String::from("edge-2")],
        "0.1.26",
    )
    .expect("every holder is let go");
    assert_eq!(
        said,
        [
            format!(
                "edge-2, which holds 203.0.113.12 and is not a member: its addresses are held by none from rules 14, as --{LET_GO} edge-2 says"
            ),
            format!(
                "ingress-7, which holds 203.0.113.9 and 198.51.100.4 and is not a member: its addresses are held by none from rules 14, as --{LET_GO} ingress-7 says"
            ),
        ]
    );
    assert!(
        judged(&Default::default(), &[], "0.1.26")
            .expect("nothing held")
            .is_empty()
    );
}

#[test]
fn a_word_for_a_node_the_run_does_not_name_is_refused() {
    let (ranges, members, controls) = cluster();
    let holders = holders_no_member(&ranges, &members, &controls);
    for given in [
        vec![String::from("ingres-7")],
        vec![String::from("ingress-7"), String::from("ingress-0")],
    ] {
        let refused = format!(
            "{:#}",
            judged(&holders, &given, "0.1.26").expect_err("a word for no holder")
        );
        assert!(
            refused.contains("names no node that holds an address and is not a member")
                && refused.contains(&format!("--{LET_GO} {}", given.last().unwrap())),
            "{refused}"
        );
    }
}
