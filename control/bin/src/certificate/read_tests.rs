use rcgen::{CertificateParams, DnType, KeyPair, SanType, date_time_ymd};

use super::Read;

fn read(certificate: &[u8], key: &[u8]) -> Option<Read> {
    super::read(certificate, key).ok()
}

/// A certificate made of `params`, signed by its own key, and that key.
fn made(params: CertificateParams) -> (String, String) {
    let key = KeyPair::generate().unwrap();
    let certificate = params.self_signed(&key).unwrap();
    (certificate.pem(), key.serialize_pem())
}

fn for_names(names: &[&str]) -> CertificateParams {
    CertificateParams::new(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

#[test]
fn a_certificate_whose_time_has_passed_or_not_yet_come_is_not_taken() {
    let mut passed = for_names(&["app.example.com"]);
    passed.not_before = date_time_ymd(2020, 1, 1);
    passed.not_after = date_time_ymd(2021, 1, 1);
    let (certificate, key) = made(passed);
    assert_eq!(read(certificate.as_bytes(), key.as_bytes()), None, "passed");
    let mut coming = for_names(&["app.example.com"]);
    coming.not_before = date_time_ymd(2090, 1, 1);
    coming.not_after = date_time_ymd(2091, 1, 1);
    let (certificate, key) = made(coming);
    assert_eq!(
        read(certificate.as_bytes(), key.as_bytes()),
        None,
        "not yet come"
    );
    let (certificate, key) = made(for_names(&["app.example.com"]));
    assert!(
        read(certificate.as_bytes(), key.as_bytes()).is_some(),
        "valid now"
    );
}

/// A certificate's hosts are the DNS names it says it is for: one that says
/// none is not taken, whatever name its subject bears, since no ingress node
/// would serve it for that name.
#[test]
fn a_certificate_that_says_no_name_in_dns_is_not_taken_whatever_its_subject_bears() {
    let mut by_address = for_names(&[]);
    by_address.subject_alt_names = vec![SanType::IpAddress("192.0.2.7".parse().unwrap())];
    by_address
        .distinguished_name
        .push(DnType::CommonName, "app.example.com");
    let (certificate, key) = made(by_address);
    assert_eq!(
        read(certificate.as_bytes(), key.as_bytes()),
        None,
        "a SAN of an address alone"
    );
    let mut no_alternatives = for_names(&[]);
    no_alternatives
        .distinguished_name
        .push(DnType::CommonName, "app.example.com");
    let (certificate, key) = made(no_alternatives);
    assert_eq!(
        read(certificate.as_bytes(), key.as_bytes()),
        None,
        "a common name and no alternative names"
    );
    let mut both = for_names(&["app.example.com"]);
    both.distinguished_name
        .push(DnType::CommonName, "other.example.com");
    let (certificate, key) = made(both);
    assert_eq!(
        read(certificate.as_bytes(), key.as_bytes()).map(|read| read.hostnames),
        Some(vec![String::from("app.example.com")]),
        "its common name is never one of its hosts"
    );
}

#[test]
fn a_chain_is_taken_only_when_every_certificate_of_it_reads() {
    let (leaf, key) = made(for_names(&["app.example.com"]));
    let (other, _) = made(for_names(&["ca.example.com"]));
    let whole = format!("{leaf}{other}");
    assert!(
        read(whole.as_bytes(), key.as_bytes()).is_some(),
        "a chain that reads"
    );
    let broken = format!("{leaf}-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
    assert_eq!(
        read(broken.as_bytes(), key.as_bytes()),
        None,
        "a chain whose second does not read"
    );
}

/// A certificate whose validity begins within five minutes of the judging
/// node's clock is valid now, as one just issued by an authority that does
/// not backdate is, judged by a clock a little behind; one beginning later
/// is not. When it runs out is judged to the second.
#[test]
fn a_certificate_beginning_within_five_minutes_is_valid_now() {
    let mut params = for_names(&["app.example.com"]);
    params.not_before = date_time_ymd(2030, 1, 1);
    params.not_after = date_time_ymd(2031, 1, 1);
    let (certificate, _) = made(params);
    let der =
        <rustls::pki_types::CertificateDer as rustls::pki_types::pem::PemObject>::from_pem_slice(
            certificate.as_bytes(),
        )
        .unwrap();
    let (_, parsed) = x509_parser::parse_x509_certificate(&der).unwrap();
    let validity = parsed.validity();
    let begins = validity.not_before.timestamp();
    let ends = validity.not_after.timestamp();
    assert_eq!(
        super::valid_at(validity, begins - 4 * 60),
        Ok(()),
        "begins in four minutes"
    );
    assert_eq!(
        super::valid_at(validity, begins - 6 * 60),
        Err(String::from(
            "its certificate is valid only from 2030-01-01T00:00:00Z"
        )),
        "begins in six minutes"
    );
    assert_eq!(
        super::valid_at(validity, ends),
        Ok(()),
        "the second it runs out"
    );
    assert_eq!(
        super::valid_at(validity, ends + 1),
        Err(String::from(
            "its certificate has run out (2031-01-01T00:00:00Z)"
        )),
        "a second after"
    );
}
