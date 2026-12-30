use virtax_cluster::proto::{Range, range::Held};

use super::*;

fn range(name: &str, blocks: &[&str], held: &[(&str, &str)]) -> Range {
    Range {
        name: name.to_owned(),
        blocks: blocks.iter().map(|block| (*block).to_owned()).collect(),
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

fn addresses(said: &[&str]) -> Vec<String> {
    said.iter().map(|address| (*address).to_owned()).collect()
}

/// Before its first report after the join, a node's address in a range is
/// waited for; once the range names it as the holder, it is held.
#[test]
fn an_address_a_range_has_is_waited_for_until_the_node_holds_it() {
    let ranges = [range("ports", &["10.210.0.10/32"], &[])];
    assert_eq!(
        holds_of("ingress-0", &addresses(&["10.210.0.10"]), &ranges).waiting,
        ["10.210.0.10"]
    );
    let ranges = [range(
        "ports",
        &["10.210.0.10/32"],
        &[("10.210.0.10", "ingress-0")],
    )];
    assert_eq!(
        holds_of("ingress-0", &addresses(&["10.210.0.10"]), &ranges),
        Holds {
            held: addresses(&["10.210.0.10"]),
            ..Holds::default()
        }
    );
}

/// An address no range has is never held, and is not waited for; one
/// another node holds is said, and not waited for either.
#[test]
fn an_address_no_range_has_or_another_node_holds_is_not_waited_for() {
    let ranges = [
        range(
            "web",
            &["198.51.100.0/24"],
            &[("198.51.100.10", "ingress-1")],
        ),
        range("ports", &["203.0.113.5"], &[]),
    ];
    let holds = holds_of(
        "ingress-0",
        &addresses(&["192.0.2.1", "198.51.100.10/32"]),
        &ranges,
    );
    assert!(
        holds.waiting.is_empty() && holds.held.is_empty(),
        "{holds:?}"
    );
    assert_eq!(
        holds.another,
        [("198.51.100.10".to_owned(), "ingress-1".to_owned())]
    );
}

/// An address in a range for hosts and in one for ports, as a cluster with
/// one outside address has it, is held once it is held in both.
#[test]
fn an_address_in_two_ranges_is_held_once_both_say_so() {
    let one = "203.0.113.5";
    let half = [
        range("web", &[one], &[(one, "ingress-0")]),
        range("ports", &[one], &[]),
    ];
    assert_eq!(
        holds_of("ingress-0", &addresses(&[one]), &half).waiting,
        [one]
    );
    let whole = [
        range("web", &[one], &[(one, "ingress-0")]),
        range("ports", &[one], &[(one, "ingress-0")]),
    ];
    let holds = holds_of("ingress-0", &addresses(&[one]), &whole);
    assert!(holds.waiting.is_empty() && holds.held == [one], "{holds:?}");
}

/// `up` waits, after an ingress node's join, for the cluster to record its
/// holds, before it goes on: a public port asked for at once is then served.
#[test]
fn up_waits_for_a_joined_ingress_node_s_holds() {
    let up = include_str!("up.rs");
    let joined = up.find(".join_ingress(").expect("up joins ingress nodes");
    let waited = up[joined..]
        .find(".wait_for_ingress_holds(")
        .expect("and then waits for their holds");
    assert!(
        !up[joined..joined + waited].contains("\n    for name in "),
        "the wait is in the same loop as the join"
    );
}

/// One ready line: an address another node holds is said on it, with its
/// holder, and not as a warning of its own.
#[test]
fn the_ready_line_says_what_another_node_holds() {
    let ready = crate::up::ingress_ready_said("ingress-0", &Holds::default());
    assert_eq!(ready, "ingress 'ingress-0' is healthy and ready");
    let without = crate::up::ingress_ready_said(
        "ingress-0",
        &Holds {
            another: vec![("198.51.100.10".to_owned(), "ingress-1".to_owned())],
            ..Holds::default()
        },
    );
    assert_eq!(
        without,
        "ingress 'ingress-0' is healthy and ready, without 198.51.100.10 (held by 'ingress-1')"
    );
}
