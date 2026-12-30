use super::*;

const NAME: &str = "_acme-challenge.example.com";

/// A state at `rules` with the zone example.com and two certificates proven
/// over DNS: `apex` for example.com and `wild` for *.example.com, whose
/// proofs are under one name.
fn at(rules: u32) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    let Ok(_) = state.put::<Zones>(proto::Zone {
        id: String::from("z-1"),
        domain: String::from("example.com"),
        ..Default::default()
    });
    for (id, hostname) in [("apex", "example.com"), ("wild", "*.example.com")] {
        let Ok(_) = state.put::<Certificates>(proto::KeptCertificate {
            certificate: Some(proto::Certificate {
                id: String::from(id),
                hostnames: vec![String::from(hostname)],
                ..Default::default()
            }),
            ..Default::default()
        });
    }
    state
}

fn proven(state: &mut State, certificate: &str, value: &str) {
    prove(
        state,
        proto::Prove {
            certificate: String::from(certificate),
            dns: vec![proto::DnsProof {
                name: String::from(NAME),
                value: String::from(value),
            }],
            http: Vec::new(),
        },
    )
    .unwrap();
}

/// The values of the proof record, none when it is gone.
fn values(state: &State) -> Vec<String> {
    state
        .table::<Zones>()
        .in_order()
        .flat_map(|zone| zone.records.iter())
        .filter(|record| record.name == NAME && record.kind() == proto::RecordKind::Txt)
        .flat_map(|record| record.values.clone())
        .collect()
}

/// From the fourteenth rules two certificates proven at once under one name
/// each take away only their own value, whichever ends first, and the record
/// goes with the last; nothing of the first is left for it to prove again.
#[test]
fn from_the_fourteenth_rules_the_end_of_one_proving_leaves_the_other_s_value() {
    for (first, second) in [("apex", "wild"), ("wild", "apex")] {
        let mut state = at(crate::rules::FOURTEENTH);
        proven(&mut state, "apex", "a");
        proven(&mut state, "wild", "w");
        assert_eq!(values(&state), ["a", "w"]);
        assert!(proving_left(&state, "apex") && proving_left(&state, "wild"));
        proved(&mut state, first).unwrap();
        let left = if second == "wild" { "w" } else { "a" };
        assert_eq!(values(&state), [left], "{first} ended first");
        assert!(!proving_left(&state, first), "the other's value is not its");
        assert!(proving_left(&state, second));
        proved(&mut state, second).unwrap();
        assert!(values(&state).is_empty(), "the record goes with the last");
        assert!(!proving_left(&state, second));
    }
}

/// A failed attempt ends its proving as a passed one does, and a removed
/// certificate takes its own value: either leaves the other's.
#[test]
fn a_failed_proving_and_a_removed_certificate_leave_the_other_s_value() {
    let mut state = at(crate::rules::FOURTEENTH);
    proven(&mut state, "apex", "a");
    proven(&mut state, "wild", "w");
    remove_certificate(
        &mut state,
        proto::RemoveCertificate {
            certificate: String::from("apex"),
        },
    )
    .unwrap();
    assert_eq!(values(&state), ["w"]);
    proven(&mut state, "wild", "w2");
    assert_eq!(values(&state), ["w", "w2"], "tried again with a new order");
    proved(&mut state, "wild").unwrap();
    assert!(values(&state).is_empty());
}

/// A value put before the fourteenth rules is kept by no certificate: the
/// end of a proving from them on takes it with its own, and leaves only the
/// values another certificate keeps.
#[test]
fn a_value_from_before_the_raise_goes_with_the_next_end_of_a_proving() {
    let mut state = at(crate::rules::FOURTEENTH - 1);
    proven(&mut state, "apex", "a");
    state.set_rules(crate::rules::FOURTEENTH);
    proven(&mut state, "wild", "w");
    assert!(
        proving_left(&state, "apex"),
        "its value from before is kept by none"
    );
    assert!(proving_left(&state, "wild"));
    proved(&mut state, "apex").unwrap();
    assert_eq!(values(&state), ["w"], "the value the other keeps stays");
    proven(&mut state, "apex", "a2");
    proved(&mut state, "wild").unwrap();
    assert_eq!(values(&state), ["a2"]);
    proved(&mut state, "apex").unwrap();
    assert!(values(&state).is_empty(), "nothing is left behind");
}

/// Before the fourteenth rules the end of one proving takes the record
/// whole, as every build before did, and nothing is kept with a certificate.
#[test]
fn before_the_fourteenth_rules_the_record_is_taken_whole() {
    let mut state = at(crate::rules::FOURTEENTH - 1);
    proven(&mut state, "apex", "a");
    proven(&mut state, "wild", "w");
    assert!(
        state
            .table::<Certificates>()
            .in_order()
            .all(|kept| kept.proofs.is_empty())
    );
    assert!(proving_left(&state, "wild"));
    proved(&mut state, "apex").unwrap();
    assert!(values(&state).is_empty());
}
