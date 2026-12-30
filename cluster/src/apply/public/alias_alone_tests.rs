use super::super::{Outcome, apply_to};
use super::*;
use crate::state::State;
use proto::change::Change;

fn record(name: &str, kind: proto::RecordKind, by: By) -> proto::DnsRecord {
    proto::DnsRecord {
        name: name.to_owned(),
        kind: kind as i32,
        values: vec!["198.51.100.1".to_owned()],
        ttl: 60,
        by: by as i32,
    }
}

/// A zone with a record the cluster made, a caller's record and a
/// caller's alias, and, as a cluster that rested at the tenth may hold
/// them, a caller's alias beside the cluster's record and one at the
/// zone's own name.
fn zone(rules: u32) -> State {
    let mut state = State::default();
    state.set_rules(rules);
    let Ok(_) = state.put::<Zones>(proto::Zone {
        id: "z-1".to_owned(),
        domain: "example.com".to_owned(),
        records: vec![
            record("app.example.com", proto::RecordKind::A, By::Cluster),
            record("app.example.com", proto::RecordKind::Cname, By::Caller),
            record("example.com", proto::RecordKind::Cname, By::Caller),
            record("mine.example.com", proto::RecordKind::A, By::Caller),
            record("alias.example.com", proto::RecordKind::Cname, By::Caller),
        ],
        ..Default::default()
    });
    state
}

fn set(state: &mut State, name: &str, kind: proto::RecordKind) -> Outcome {
    apply_to(
        state,
        proto::Change {
            change: Some(Change::SetRecord(proto::SetRecord {
                zone: "z-1".to_owned(),
                name: name.to_owned(),
                kind: kind as i32,
                values: vec!["target.example.".to_owned()],
                ttl: 60,
            })),
        },
    )
}

fn refused_as(outcome: Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => refusal.detail_type,
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

/// From the eleventh rules the record holds at the change what control
/// held only in its own look: an alias alone on its name (AliasAlone), and
/// never hiding what the cluster answers (MadeByCluster), nothing changed
/// by a refusal; below them a change is applied as the tenth rules did.
#[test]
fn from_the_eleventh_rules_an_alias_is_alone_and_hides_nothing_at_the_change() {
    for (name, kind, refusal) in [
        (
            "mine.example.com",
            proto::RecordKind::Cname,
            "virtax.cluster.AliasAlone",
        ),
        (
            "alias.example.com",
            proto::RecordKind::Txt,
            "virtax.cluster.AliasAlone",
        ),
        (
            "app.example.com",
            proto::RecordKind::Cname,
            "virtax.cluster.MadeByCluster",
        ),
        (
            "Example.com.",
            proto::RecordKind::Cname,
            "virtax.cluster.MadeByCluster",
        ),
    ] {
        let mut state = zone(11);
        let before = state.table::<Zones>().get(&"z-1".to_owned()).cloned();
        assert_eq!(
            refused_as(set(&mut state, name, kind)),
            refusal,
            "{name} {kind:?}"
        );
        assert_eq!(
            state.table::<Zones>().get(&"z-1".to_owned()).cloned(),
            before,
            "{name}: nothing changed"
        );
        let mut tenth = zone(10);
        assert!(
            matches!(set(&mut tenth, name, kind), Outcome::Done(_)),
            "{name} {kind:?} below the eleventh rules"
        );
    }
    for (name, kind) in [
        ("alias.example.com", proto::RecordKind::Cname),
        ("mine.example.com", proto::RecordKind::Txt),
        ("other.example.com", proto::RecordKind::Cname),
    ] {
        let mut state = zone(11);
        assert!(
            matches!(set(&mut state, name, kind), Outcome::Done(_)),
            "{name} {kind:?}"
        );
    }
}

/// At the raise to the eleventh rules a caller's alias on a name that has a
/// record the cluster made goes; one at the zone's own name, and every
/// other record, stays.
#[test]
fn at_the_raise_a_callers_alias_beside_the_clusters_record_goes() {
    let mut state = zone(10);
    crate::apply::eleventh::at_the_raise(
        &mut state,
        &proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: Vec::new(),
        },
    );
    let records: Vec<(String, i32, i32)> = state
        .table::<Zones>()
        .get(&"z-1".to_owned())
        .expect("the zone")
        .records
        .iter()
        .map(|record| (record.name.clone(), record.kind, record.by))
        .collect();
    let cname = proto::RecordKind::Cname as i32;
    assert!(
        !records.contains(&("app.example.com".to_owned(), cname, By::Caller as i32)),
        "{records:?}"
    );
    for kept in [
        ("app.example.com", proto::RecordKind::A, By::Cluster),
        ("example.com", proto::RecordKind::Cname, By::Caller),
        ("mine.example.com", proto::RecordKind::A, By::Caller),
        ("alias.example.com", proto::RecordKind::Cname, By::Caller),
    ] {
        assert!(
            records.contains(&(kept.0.to_owned(), kept.1 as i32, kept.2 as i32)),
            "{kept:?} in {records:?}"
        );
    }
}
