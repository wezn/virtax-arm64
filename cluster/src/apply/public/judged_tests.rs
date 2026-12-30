use super::super::{Outcome, apply_to};
use super::*;
use crate::state::State;
use proto::change::Change;
use sha2::Digest as _;

fn reference(name: &str) -> model::SecretRef {
    model::SecretRef {
        store: "sto_1".to_owned(),
        name: name.to_owned(),
    }
}

/// A cluster at `rules` with a store holding a certificate's two secrets,
/// sealed as `CERT-1` and `KEY-1`, and the certificate c1 made from them.
fn cluster(rules: u32) -> State {
    let mut state = State::default();
    state.set_rules(rules);
    let Ok(_) = state.put::<crate::state::Stores>(proto::KeptStore {
        store: Some(model::SecretStore {
            id: "sto_1".to_owned(),
            secrets: vec!["cert".to_owned(), "key".to_owned()],
            ..Default::default()
        }),
        sealed: [
            ("cert".to_owned(), b"CERT-1".to_vec()),
            ("key".to_owned(), b"KEY-1".to_vec()),
        ]
        .into(),
        set: Default::default(),
    });
    let Ok(_) = state.put::<Certificates>(proto::KeptCertificate {
        certificate: Some(proto::Certificate {
            id: "c1".to_owned(),
            hostnames: vec!["app.example.com".to_owned()],
            source: Some(Source::Secrets(FromSecrets {
                certificate: Some(reference("cert")),
                key: Some(reference("key")),
            })),
            ..Default::default()
        }),
        ..Default::default()
    });
    state
}

fn digest(bytes: &[u8]) -> Vec<u8> {
    sha2::Sha256::digest(bytes).to_vec()
}

fn judged(
    certificate: &[u8],
    key: &[u8],
    verdict: proto::certificate_judged::Verdict,
) -> proto::CertificateJudged {
    proto::CertificateJudged {
        certificate: "c1".to_owned(),
        certificate_read: digest(certificate),
        key_read: digest(key),
        verdict: Some(verdict),
    }
}

fn set_cert(state: &mut State, sealed: &[u8], judged: Vec<proto::CertificateJudged>) {
    let outcome = apply_to(
        state,
        proto::Change {
            change: Some(Change::SetSecret(proto::SetSecret {
                secret: Some(reference("cert")),
                sealed: sealed.to_vec(),
                made: None,
                judged,
            })),
        },
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

fn c1(state: &State) -> proto::KeptCertificate {
    state
        .table::<Certificates>()
        .get(&"c1".to_owned())
        .cloned()
        .expect("c1")
}

use proto::certificate_judged::Verdict;

/// From the eleventh rules a set of a certificate's secret takes the
/// proposing node's verdict only while the secrets still hold what it read:
/// a pair found whole is the one shown, with the key its secret holds; one
/// that cannot be shown says why and leaves the pair shown before; one read
/// of other secrets is left.
#[test]
fn a_verdict_is_taken_only_while_the_secrets_hold_what_was_read() {
    let mut state = cluster(11);
    set_cert(
        &mut state,
        b"CERT-2",
        vec![judged(
            b"CERT-2",
            b"KEY-1",
            Verdict::Chain("CHAIN-2".to_owned()),
        )],
    );
    let shown = c1(&state).shown.expect("shown");
    assert_eq!(shown.chain, "CHAIN-2");
    assert_eq!(shown.key, b"KEY-1", "the key its key's secret holds");
    set_cert(
        &mut state,
        b"CERT-3",
        vec![judged(
            b"CERT-3",
            b"KEY-1",
            Verdict::Why("its key does not go with its certificate".to_owned()),
        )],
    );
    let kept = c1(&state);
    assert_eq!(
        kept.shown.as_ref().map(|shown| shown.chain.as_str()),
        Some("CHAIN-2"),
        "the pair before goes on"
    );
    assert_eq!(
        kept.certificate
            .and_then(|certificate| certificate.why)
            .as_deref(),
        Some("its key does not go with its certificate")
    );
    set_cert(
        &mut state,
        b"CERT-4",
        vec![judged(
            b"CERT-4",
            b"KEY-0",
            Verdict::Chain("CHAIN-4".to_owned()),
        )],
    );
    assert_eq!(
        c1(&state).shown.map(|shown| shown.chain),
        Some("CHAIN-2".to_owned()),
        "read of a key the secret no longer holds: left"
    );
}

/// Below the eleventh rules a set takes no verdict: the record keeps no
/// pair, as the tenth rules did.
#[test]
fn below_the_eleventh_rules_a_set_takes_no_verdict() {
    let mut state = cluster(10);
    set_cert(
        &mut state,
        b"CERT-2",
        vec![judged(
            b"CERT-2",
            b"KEY-1",
            Verdict::Chain("CHAIN-2".to_owned()),
        )],
    );
    assert_eq!(c1(&state).shown, None);
}

/// At the raise to the eleventh rules a certificate made elsewhere is shown
/// with the pair its secrets hold then, as the proposing node found it.
#[test]
fn at_the_raise_a_certificate_is_shown_with_the_pair_its_secrets_hold() {
    let mut state = cluster(10);
    crate::apply::eleventh::at_the_raise(
        &mut state,
        &proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: vec![judged(
                b"CERT-1",
                b"KEY-1",
                Verdict::Chain("CHAIN-1".to_owned()),
            )],
        },
    );
    let shown = c1(&state).shown.expect("shown");
    assert_eq!(
        (shown.chain.as_str(), shown.key.as_slice()),
        ("CHAIN-1", &b"KEY-1"[..])
    );
}

/// JudgeCertificates, from the eleventh rules, takes each verdict as a set
/// does; below them it is refused as an empty change, as by every build
/// before.
#[test]
fn certificates_judged_again_are_taken_from_the_eleventh_rules_only() {
    let judge = |state: &mut State| {
        apply_to(
            state,
            proto::Change {
                change: Some(Change::JudgeCertificates(proto::JudgeCertificates {
                    judged: vec![judged(
                        b"CERT-1",
                        b"KEY-1",
                        Verdict::Chain("CHAIN-1".to_owned()),
                    )],
                })),
            },
        )
    };
    let mut state = cluster(11);
    assert!(matches!(judge(&mut state), Outcome::Done(_)));
    let kept = c1(&state);
    assert_eq!(
        kept.shown.map(|shown| shown.chain).as_deref(),
        Some("CHAIN-1")
    );
    assert_eq!(
        kept.judged_certificate,
        digest(b"CERT-1"),
        "what it was read of is kept"
    );
    let mut tenth = cluster(10);
    assert!(matches!(judge(&mut tenth), Outcome::Refused(_)));
    assert_eq!(c1(&tenth).shown, None);
}
