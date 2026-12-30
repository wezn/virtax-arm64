use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::sign::CertifiedKey;
use tonic::{Request, Response, Status};
use virtax_cluster::apply::covers;
use virtax_cluster::proto::{
    Certificate, GivenCertificate, IssueCertificate, NoSuchCertificate, NotACertificate,
    RemoveCertificate, Removed, RenewCertificate, UpdateCertificate, certificate::Source,
    certificate::State, change::Change,
};
use virtax_control_api::certificate::certificate_server::Certificate as Service;
use virtax_control_api::certificate::{
    GetRequest, GivenRequest, IssueRequest, ListAnswer, ListRequest, ReadyRequest, RemoveAnswer,
    RemoveRequest, RenewRequest, UpdateRequest,
};
use virtax_machine::proto::{NoSuchSecret, SecretRef};
use x509_parser::extensions::GeneralName;

use crate::api::{Api, Kind, new_id, now};
use crate::failure::refused;
use crate::things::matches;

#[derive(Debug, PartialEq)]
pub struct Read {
    pub hostnames: Vec<String>,
    pub expires: i64,
}

/// What a certificate made elsewhere covers and when it runs out, read from
/// it and its key; which check refused it, for the log, when they do not go together, when a certificate of
/// its chain does not read, when it is not valid now ([`valid_now`]), or when it names no
/// name in DNS among the names it says it is for (its subject alternative
/// names): its subject's common name is never one, whatever it bears, as
/// every ingress node serves it.
pub fn read(certificate: &[u8], key: &[u8]) -> Result<Read, String> {
    let key =
        PrivateKeyDer::from_pem_slice(key).map_err(|_| String::from("its key does not read"))?;
    let chain = CertificateDer::pem_slice_iter(certificate)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| String::from("its certificate does not read"))?;
    let first = chain
        .first()
        .ok_or_else(|| String::from("its certificate secret holds no certificate"))?
        .clone();
    let (_, parsed) = x509_parser::parse_x509_certificate(&first)
        .map_err(|_| String::from("its certificate does not read"))?;
    if !chain
        .iter()
        .skip(1)
        .all(|other| x509_parser::parse_x509_certificate(other).is_ok())
    {
        return Err(String::from("a certificate of its chain does not read"));
    }
    valid_now(parsed.validity())?;
    let signing = rustls::crypto::ring::default_provider()
        .key_provider
        .load_private_key(key)
        .map_err(|_| String::from("its key is of no kind an ingress node serves"))?;
    CertifiedKey::new(vec![first.clone()], signing)
        .keys_match()
        .map_err(|_| String::from("its key is not its certificate's"))?;
    let alternatives = parsed
        .subject_alternative_name()
        .map_err(|_| String::from("its alternative names do not read"))?;
    let hostnames: Vec<String> = alternatives
        .iter()
        .flat_map(|names| names.value.general_names.iter())
        .filter_map(|name| match name {
            GeneralName::DNSName(name) => Some(name.to_lowercase()),
            _ => None,
        })
        .collect();
    if hostnames.is_empty() {
        return Err(String::from("it says no name in DNS it is for"));
    }
    Ok(Read {
        hostnames,
        expires: parsed.validity().not_after.timestamp(),
    })
}

/// How far ahead of the judging node's clock a certificate's validity may
/// begin and it still be valid now: a certificate issued a moment ago by an
/// authority that does not backdate, judged by a node whose clock runs a
/// little behind, is taken. When it runs out is judged to the second.
pub const AHEAD: i64 = 5 * 60;

/// Whether a certificate of `validity` is valid at `now`, in seconds since
/// the epoch, as a pair given or renewed is judged: begun, or beginning
/// within [`AHEAD`], and not yet run out; otherwise which way it is not, and
/// since or until when, in the one wording both judgings say.
pub fn valid_at(validity: &x509_parser::certificate::Validity, now: i64) -> Result<(), String> {
    if validity.not_before.timestamp() > now.saturating_add(AHEAD) {
        return Err(format!(
            "its certificate is valid only from {}",
            moment(validity.not_before.timestamp())
        ));
    }
    if now > validity.not_after.timestamp() {
        return Err(format!(
            "its certificate has run out ({})",
            moment(validity.not_after.timestamp())
        ));
    }
    Ok(())
}

/// A moment, in seconds since the epoch, as a person reads it: in UTC, to the
/// second.
fn moment(seconds: i64) -> String {
    jiff::Timestamp::from_second(seconds).map_or_else(
        |_| format!("{seconds} s after the epoch"),
        |at| at.to_string(),
    )
}

/// [`valid_at`] this node's clock now.
pub fn valid_now(validity: &x509_parser::certificate::Validity) -> Result<(), String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        });
    valid_at(validity, now)
}

impl Api {
    /// The secret's value, opened, and the sealed value it was opened from.
    fn secret(&self, secret: &SecretRef) -> Result<(Vec<u8>, Vec<u8>), Status> {
        let missing = || {
            refused(&NoSuchSecret {
                secret: Some(secret.clone()),
            })
        };
        let state = self.state();
        let sealed = state
            .table::<virtax_cluster::state::Stores>()
            .get(&secret.store)
            .and_then(|kept| kept.sealed.get(&secret.name))
            .ok_or_else(missing)?;
        let key = self.cluster.common().kek.as_ref().ok_or_else(|| {
            Status::failed_precondition("the configuration has no kek to keep secrets with")
        })?;
        let opened = virtax_cluster::kek::open(key, sealed)
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok((opened, sealed.clone()))
    }
}

/// `certificate` as it is shown at `now`: one issued whose time has passed
/// with no new one is expired, whatever kept it from being renewed.
pub(crate) fn shown(mut certificate: Certificate, now: std::time::SystemTime) -> Certificate {
    let passed = certificate.expires.as_ref().is_some_and(|expires| {
        std::time::SystemTime::UNIX_EPOCH
            + std::time::Duration::from_secs(u64::try_from(expires.seconds).unwrap_or(0))
            <= now
    });
    if passed && certificate.state() == State::Issued {
        certificate.set_state(State::Expired);
    }
    certificate
}

fn state_of(certificate: &Certificate) -> State {
    State::try_from(certificate.state).unwrap_or(State::Pending)
}

#[tonic::async_trait]
impl Service for Api {
    async fn given(&self, request: Request<GivenRequest>) -> Result<Response<Certificate>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let certificate = request.certificate.unwrap_or_default();
        let key = request.key.unwrap_or_default();
        let (certificate_pem, certificate_read) = self.secret(&certificate)?;
        let (key_pem, key_read) = self.secret(&key)?;
        let read = read(&certificate_pem, &key_pem).map_err(|why| {
            tracing::info!(
                certificate = %certificate.name,
                key = %key.name,
                why,
                "a certificate made elsewhere is refused"
            );
            refused(&NotACertificate {
                certificate: Some(certificate.clone()),
                key: Some(key.clone()),
            })
        })?;
        self.propose(Change::GivenCertificate(GivenCertificate {
            id: new_id(Kind::Certificate)?,
            made: Some(now()),
            certificate: Some(certificate),
            key: Some(key),
            hostnames: read.hostnames,
            expires: Some(prost_types::Timestamp {
                seconds: read.expires,
                nanos: 0,
            }),
            described: request.described,
            certificate_read,
            key_read,
        }))
        .await
        .map(|certificate| Response::new(shown(certificate, std::time::SystemTime::now())))
    }

    async fn issue(&self, request: Request<IssueRequest>) -> Result<Response<Certificate>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let issuer = self.chosen(&request.issuer)?;
        self.propose(Change::IssueCertificate(IssueCertificate {
            id: new_id(Kind::Certificate)?,
            made: Some(now()),
            hostnames: request.hostnames,
            issuer: Some(issuer),
            described: request.described,
        }))
        .await
        .map(|certificate| Response::new(shown(certificate, std::time::SystemTime::now())))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Certificate>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.state()
            .table::<virtax_cluster::state::Certificates>()
            .get(&request.certificate)
            .and_then(|kept| kept.certificate.clone())
            .map(|certificate| Response::new(shown(certificate, std::time::SystemTime::now())))
            .ok_or_else(|| {
                refused(&NoSuchCertificate {
                    certificate: request.certificate,
                })
            })
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let covering = request
            .covering
            .as_deref()
            .map(virtax_cluster::apply::dns_name);
        Ok(Response::new(ListAnswer {
            certificates: self
                .state()
                .taken_order::<virtax_cluster::state::Certificates>()
                .filter_map(|kept| kept.certificate.clone())
                .map(|certificate| shown(certificate, std::time::SystemTime::now()))
                .filter(|certificate| {
                    request.issuer.as_ref().is_none_or(|issuer| {
                        matches!(&certificate.source, Some(Source::Issuer(from)) if from.issuer == *issuer)
                    })
                })
                .filter(|certificate| {
                    covering.as_ref().is_none_or(|name| {
                        certificate
                            .hostnames
                            .iter()
                            .any(|hostname| covers(hostname, name))
                    })
                })
                .filter(|certificate| matches(certificate, request.matching.as_ref()))
                .collect(),
        }))
    }

    async fn update(
        &self,
        request: Request<UpdateRequest>,
    ) -> Result<Response<Certificate>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::UpdateCertificate(UpdateCertificate {
            certificate: request.certificate,
            described: request.described,
        }))
        .await
        .map(|certificate| Response::new(shown(certificate, std::time::SystemTime::now())))
    }

    async fn ready(&self, request: Request<ReadyRequest>) -> Result<Response<Certificate>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.until_found(|state| {
            match state
                .table::<virtax_cluster::state::Certificates>()
                .get(&request.certificate)
                .and_then(|kept| kept.certificate.as_ref())
            {
                None => Some(Err(refused(&NoSuchCertificate {
                    certificate: request.certificate.clone(),
                }))),
                Some(certificate) if state_of(certificate) != State::Pending => {
                    Some(Ok(certificate.clone()))
                }
                Some(_) => None,
            }
        })
        .await
        .map(|certificate| Response::new(shown(certificate, std::time::SystemTime::now())))
    }

    async fn renew(&self, request: Request<RenewRequest>) -> Result<Response<Certificate>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::RenewCertificate(RenewCertificate {
            certificate: request.certificate,
        }))
        .await
        .map(|certificate| Response::new(shown(certificate, std::time::SystemTime::now())))
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose::<Removed>(Change::RemoveCertificate(RemoveCertificate {
            certificate: request.certificate,
        }))
        .await
        .map(|removed| {
            Response::new(RemoveAnswer {
                removed: removed.removed,
            })
        })
    }
}

#[cfg(test)]
mod read_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn read(certificate: &[u8], key: &[u8]) -> Option<Read> {
        super::read(certificate, key).ok()
    }

    const CERTIFICATE: &[u8] = include_bytes!("../tests/fixtures/certificate.pem");
    const KEY: &[u8] = include_bytes!("../tests/fixtures/key.pem");

    #[test]
    fn a_given_certificate_says_the_names_it_covers_and_when_it_runs_out() {
        let read = read(CERTIFICATE, KEY).unwrap();
        assert_eq!(read.hostnames, ["app.example.com", "*.preview.example.com"]);
        assert!(read.expires > 2_000_000_000);
        assert!(super::read(KEY, KEY).is_err());
        assert!(super::read(CERTIFICATE, CERTIFICATE).is_err());
        assert!(super::read(b"nonsense", KEY).is_err());
    }

    macro_rules! given {
        ($name:literal) => {
            include_bytes!(concat!("../tests/fixtures/given/", $name, ".pem")).as_slice()
        };
    }

    #[test]
    fn the_certificate_secret_is_read_as_the_ingress_reads_it() {
        let taken = [
            (
                "a key block before the certificate",
                given!("rsa.key-first"),
                given!("rsa.key"),
            ),
            (
                "EC parameters before the certificate",
                given!("p256.parameters-first"),
                given!("p256.key"),
            ),
        ];
        for (what, certificate, key) in taken {
            assert!(read(certificate, key).is_some(), "{what}");
        }
        let refused = [
            (
                "a certificate labelled X509 CERTIFICATE",
                given!("rsa.x509-label"),
                given!("rsa.key"),
            ),
            (
                "a certificate labelled TRUSTED CERTIFICATE",
                given!("rsa.trusted"),
                given!("rsa.key"),
            ),
            (
                "RSA of 8192 bits, PKCS#8",
                given!("rsa8192"),
                given!("rsa8192.key"),
            ),
            (
                "RSA of 8192 bits, PKCS#1",
                given!("rsa8192"),
                given!("rsa8192.pkcs1.key"),
            ),
            (
                "P-256 without its public key, SEC1",
                given!("p256"),
                given!("p256.no-public.sec1.key"),
            ),
            (
                "P-256 without its public key, PKCS#8",
                given!("p256"),
                given!("p256.no-public.key"),
            ),
            (
                "P-256 with explicit curve parameters, SEC1",
                given!("p256"),
                given!("p256.explicit.sec1.key"),
            ),
            (
                "P-256 with explicit curve parameters, PKCS#8",
                given!("p256"),
                given!("p256.explicit.key"),
            ),
        ];
        for (what, certificate, key) in refused {
            assert_eq!(read(certificate, key), None, "{what}");
        }
    }

    #[test]
    fn a_certificate_is_given_only_with_its_own_key_of_a_kind_the_ingress_serves() {
        let served = [
            ("rsa", given!("rsa"), given!("rsa.key")),
            ("rsa", given!("rsa"), given!("rsa.pkcs1.key")),
            ("p256", given!("p256"), given!("p256.key")),
            ("p256", given!("p256"), given!("p256.sec1.key")),
            ("p384", given!("p384"), given!("p384.key")),
            ("ed25519", given!("ed25519"), given!("ed25519.key")),
        ];
        for (name, certificate, key) in served {
            let read = read(certificate, key).unwrap_or_else(|| panic!("{name} is read"));
            assert_eq!(read.hostnames, [format!("{name}.example.com")]);
        }
        let refused = [
            (
                "rsa with another rsa key",
                given!("rsa"),
                given!("rsa2.key"),
            ),
            (
                "p256 with another p256 key",
                CERTIFICATE,
                given!("p256.key"),
            ),
            (
                "ed25519 with another ed25519 key",
                given!("ed25519"),
                given!("ed25519b.key"),
            ),
            ("rsa with a p256 key", given!("rsa"), given!("p256.key")),
            (
                "p384 with an ed25519 key",
                given!("p384"),
                given!("ed25519.key"),
            ),
            (
                "ed25519 with an rsa key",
                given!("ed25519"),
                given!("rsa.key"),
            ),
            ("p521 with its own key", given!("p521"), given!("p521.key")),
            (
                "rsa 1024 with its own key",
                given!("rsa1024"),
                given!("rsa1024.key"),
            ),
        ];
        for (what, certificate, key) in refused {
            assert_eq!(read(certificate, key), None, "{what}");
        }
    }
}
