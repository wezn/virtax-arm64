use super::*;

fn pair(names: &[&str]) -> (String, String) {
    let made = rcgen::generate_simple_self_signed(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    (made.cert.pem(), made.signing_key.serialize_pem())
}

fn hosts(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// A pair is found whole only when its key goes with its certificate and
/// its names cover every host of the certificate; otherwise why says what
/// its secrets hold.
#[test]
fn a_pair_is_found_whole_only_when_it_goes_together_and_covers_every_host() {
    let (chain, key) = pair(&["*.app.example.com", "api.example.com"]);
    assert_eq!(
        verdict(
            &hosts(&["a.app.example.com", "api.example.com"]),
            chain.clone(),
            &key
        ),
        Verdict::Chain(chain.clone())
    );
    assert_eq!(
        verdict(
            &hosts(&["api.example.com", "www.example.com"]),
            chain.clone(),
            &key
        ),
        Verdict::Why("its certificate does not cover www.example.com".to_owned())
    );
    let (_, other) = pair(&["api.example.com"]);
    assert_eq!(
        verdict(&hosts(&["api.example.com"]), chain, &other),
        Verdict::Why("its key does not go with its certificate".to_owned())
    );
}

/// A new pair is judged as one given for the first time is: one whose
/// certificate has run out or is not yet valid, or whose chain holds a
/// certificate that does not read, is not shown, and why says so.
#[test]
fn a_new_pair_not_valid_now_or_not_whole_is_not_shown() {
    use rcgen::{CertificateParams, KeyPair, date_time_ymd};
    let made = |from, until| {
        let mut params = CertificateParams::new(vec![String::from("api.example.com")]).unwrap();
        params.not_before = from;
        params.not_after = until;
        let key = KeyPair::generate().unwrap();
        (params.self_signed(&key).unwrap().pem(), key.serialize_pem())
    };
    let hosts = hosts(&["api.example.com"]);
    let (passed, key) = made(date_time_ymd(2020, 1, 1), date_time_ymd(2021, 1, 1));
    assert_eq!(
        verdict(&hosts, passed, &key),
        Verdict::Why(String::from(
            "its certificate has run out (2021-01-01T00:00:00Z)"
        )),
        "run out"
    );
    let (coming, key) = made(date_time_ymd(2090, 1, 1), date_time_ymd(2091, 1, 1));
    assert_eq!(
        verdict(&hosts, coming, &key),
        Verdict::Why(String::from(
            "its certificate is valid only from 2090-01-01T00:00:00Z"
        )),
        "not yet valid"
    );
    let (chain, key) = pair(&["api.example.com"]);
    let broken = format!("{chain}-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
    assert_eq!(
        verdict(&hosts, broken, &key),
        Verdict::Why(String::from("a certificate of its chain does not read")),
        "a chain that does not read whole"
    );
    assert_eq!(
        verdict(&hosts, chain.clone(), &key),
        Verdict::Chain(chain),
        "valid now and whole"
    );
}
