use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use http_body_util::BodyExt;
use instant_acme::{BodyWrapper, BytesResponse, HttpClient};
use sha2::Digest;

use super::*;

const AT: &str = "https://acme.test";
const KEY_ID: &str = "zerossl-kid";
const NAME: &str = "app.staging.virtax.dev";

fn mac() -> Vec<u8> {
    (0..48u8)
        .map(|n| n.wrapping_mul(31).wrapping_add(7))
        .collect()
}

fn hmac(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut block = [0u8; 64];
    block[..key.len()].copy_from_slice(key);
    let inner: Vec<u8> = block.iter().map(|byte| byte ^ 0x36).collect();
    let outer: Vec<u8> = block.iter().map(|byte| byte ^ 0x5c).collect();
    let mut hashing = sha2::Sha256::new();
    hashing.update(&inner);
    hashing.update(message);
    let inside = hashing.finalize();
    let mut hashing = sha2::Sha256::new();
    hashing.update(&outer);
    hashing.update(inside);
    hashing.finalize().to_vec()
}

/// What becomes of an order once it is finalized.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    Issued,
    Invalid,
}

struct FakeOrder {
    names: Vec<String>,
    proven: Vec<bool>,
    finalized: Option<tokio::time::Instant>,
    csr: Option<Vec<u8>>,
    fate: Fate,
}

#[derive(Default)]
struct Authority {
    nonce: u64,
    bound: usize,
    orders: Vec<FakeOrder>,
    finalized: usize,
    processing: Duration,
    fate: Option<Fate>,
}

/// An ACME authority in this process, as ZeroSSL behaves: it wants an
/// external account binding and checks its HMAC, and keeps a finalized
/// order processing for as long as it is set to, on tokio's clock.
#[derive(Clone)]
struct Fake(
    Arc<Mutex<Authority>>,
    Arc<(KeyPair, rcgen::Issuer<'static, KeyPair>, String)>,
);

use rcgen::KeyPair;

impl Fake {
    fn new(processing: Duration) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let certificate = params.self_signed(&key).unwrap();
        let pem = certificate.pem();
        let issuer = rcgen::Issuer::new(params, KeyPair::from_pem(&key.serialize_pem()).unwrap());
        Self(
            Arc::new(Mutex::new(Authority {
                processing,
                ..Default::default()
            })),
            Arc::new((key, issuer, pem)),
        )
    }

    fn authority(&self) -> std::sync::MutexGuard<'_, Authority> {
        self.0.lock().unwrap()
    }

    fn order_json(&self, n: usize) -> serde_json::Value {
        let authority = self.authority();
        let order = &authority.orders[n];
        let (status, error) = match order.finalized {
            Some(at) if at.elapsed() >= authority.processing => match order.fate {
                Fate::Issued => ("valid", None),
                Fate::Invalid => (
                    "invalid",
                    Some(serde_json::json!({
                        "type": "urn:ietf:params:acme:error:serverInternal",
                        "detail": "the authority could not issue the certificate"
                    })),
                ),
            },
            Some(_) => ("processing", None),
            None if order.proven.iter().all(|proven| *proven) => ("ready", None),
            None => ("pending", None),
        };
        let mut json = serde_json::json!({
            "status": status,
            "identifiers": order.names.iter().map(|name| serde_json::json!({"type": "dns", "value": name})).collect::<Vec<_>>(),
            "authorizations": (0..order.names.len()).map(|i| format!("{AT}/authz/{n}/{i}")).collect::<Vec<_>>(),
            "finalize": format!("{AT}/finalize/{n}"),
        });
        if status == "valid" {
            json["certificate"] = serde_json::json!(format!("{AT}/cert/{n}"));
        }
        if let Some(error) = error {
            json["error"] = error;
        }
        json
    }

    fn answer(&self, path: &str, body: &[u8]) -> (u16, Option<String>, Vec<u8>) {
        let json = |value: serde_json::Value| value.to_string().into_bytes();
        if path == "/dir" {
            return (
                200,
                None,
                json(serde_json::json!({
                    "newNonce": format!("{AT}/nonce"),
                    "newAccount": format!("{AT}/account"),
                    "newOrder": format!("{AT}/order"),
                    "meta": { "externalAccountRequired": true }
                })),
            );
        }
        if path == "/nonce" {
            return (200, None, Vec::new());
        }
        let jws: serde_json::Value = serde_json::from_slice(body).unwrap();
        let payload = URL_SAFE_NO_PAD
            .decode(jws["payload"].as_str().unwrap_or(""))
            .unwrap();
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        match parts.as_slice() {
            ["account"] => {
                let asked: serde_json::Value = serde_json::from_slice(&payload).unwrap();
                let binding = &asked["externalAccountBinding"];
                let protected = binding["protected"].as_str().unwrap_or("");
                let signed = binding["payload"].as_str().unwrap_or("");
                let header: serde_json::Value =
                    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(protected).unwrap_or_default())
                        .unwrap_or_default();
                let signature = URL_SAFE_NO_PAD
                    .decode(binding["signature"].as_str().unwrap_or(""))
                    .unwrap_or_default();
                let expected = hmac(&mac(), format!("{protected}.{signed}").as_bytes());
                if header["kid"] != KEY_ID || header["alg"] != "HS256" || signature != expected {
                    return (
                        401,
                        None,
                        json(serde_json::json!({
                            "type": "urn:ietf:params:acme:error:unauthorized",
                            "detail": "the external account binding is not valid"
                        })),
                    );
                }
                self.authority().bound += 1;
                (
                    201,
                    Some(format!("{AT}/acct/1")),
                    json(serde_json::json!({"status": "valid"})),
                )
            }
            ["order"] => {
                let asked: serde_json::Value = serde_json::from_slice(&payload).unwrap();
                let names: Vec<String> = asked["identifiers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|identifier| identifier["value"].as_str().unwrap().to_owned())
                    .collect();
                let n = {
                    let mut authority = self.authority();
                    let fate = authority.fate.unwrap_or(Fate::Issued);
                    authority.orders.push(FakeOrder {
                        proven: vec![false; names.len()],
                        names,
                        finalized: None,
                        csr: None,
                        fate,
                    });
                    authority.orders.len() - 1
                };
                (
                    201,
                    Some(format!("{AT}/order/{n}")),
                    json(self.order_json(n)),
                )
            }
            ["order", n] => (200, None, json(self.order_json(n.parse().unwrap()))),
            ["authz", n, i] => {
                let (n, i): (usize, usize) = (n.parse().unwrap(), i.parse().unwrap());
                let authority = self.authority();
                let order = &authority.orders[n];
                let status = if order.proven[i] { "valid" } else { "pending" };
                (
                    200,
                    None,
                    json(serde_json::json!({
                        "identifier": {"type": "dns", "value": order.names[i]},
                        "status": status,
                        "challenges": [{"type": "dns-01", "url": format!("{AT}/chall/{n}/{i}"), "token": format!("token-{n}-{i}"), "status": status}]
                    })),
                )
            }
            ["chall", n, i] => {
                let (n, i): (usize, usize) = (n.parse().unwrap(), i.parse().unwrap());
                self.authority().orders[n].proven[i] = true;
                (
                    200,
                    None,
                    json(
                        serde_json::json!({"type": "dns-01", "url": format!("{AT}/chall/{n}/{i}"), "token": format!("token-{n}-{i}"), "status": "valid"}),
                    ),
                )
            }
            ["finalize", n] => {
                let n: usize = n.parse().unwrap();
                let asked: serde_json::Value = serde_json::from_slice(&payload).unwrap();
                let csr = URL_SAFE_NO_PAD
                    .decode(asked["csr"].as_str().unwrap())
                    .unwrap();
                {
                    let mut authority = self.authority();
                    authority.finalized += 1;
                    let order = &mut authority.orders[n];
                    order.csr = Some(csr);
                    order.finalized = Some(tokio::time::Instant::now());
                }
                (200, None, json(self.order_json(n)))
            }
            ["cert", n] => {
                let n: usize = n.parse().unwrap();
                let csr = self.authority().orders[n].csr.clone().unwrap();
                let request =
                    rcgen::CertificateSigningRequestParams::from_der(&csr.into()).unwrap();
                let leaf = request.signed_by(&self.1.1).unwrap();
                (
                    200,
                    None,
                    format!("{}{}", leaf.pem(), self.1.2).into_bytes(),
                )
            }
            other => panic!("the fake authority has no {other:?}"),
        }
    }
}

impl HttpClient for Fake {
    fn request(
        &self,
        request: http::Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = Result<BytesResponse, Error>> + Send>> {
        let fake = self.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            let body = request
                .into_body()
                .collect()
                .await
                .map(|collected| collected.to_bytes())
                .unwrap_or_default();
            let (status, location, answer) = fake.answer(&path, &body);
            let nonce = {
                let mut authority = fake.authority();
                authority.nonce += 1;
                format!("nonce-{}", authority.nonce)
            };
            let mut response = http::Response::builder()
                .status(status)
                .header("Replay-Nonce", nonce)
                .header("Content-Type", "application/json");
            if let Some(location) = location {
                response = response.header("Location", location);
            }
            let (parts, ()) = response.body(()).unwrap().into_parts();
            Ok(BytesResponse {
                parts,
                body: Box::new(Bytes::from(answer)),
            })
        })
    }
}

/// The agreed state's part of it, in memory: what survives a restart.
#[derive(Default)]
struct Kept {
    ordered: Mutex<HashMap<String, Ordered>>,
    proofs: Mutex<usize>,
    /// Whether a proof is in place.
    proving: Mutex<bool>,
    /// How many of the next asks to take the proof away fail.
    failing: Mutex<usize>,
}

impl Keeper for Kept {
    fn ordered(&self, certificate: &str) -> Option<Ordered> {
        self.ordered.lock().unwrap().get(certificate).cloned()
    }

    async fn order(&self, certificate: &str, ordered: Option<Ordered>) -> Result<(), String> {
        let mut kept = self.ordered.lock().unwrap();
        match ordered {
            Some(ordered) => kept.insert(certificate.to_owned(), ordered),
            None => kept.remove(certificate),
        };
        Ok(())
    }

    fn seal(&self, plain: &[u8]) -> Result<Vec<u8>, String> {
        Ok([b"sealed:".as_slice(), plain].concat())
    }

    fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, String> {
        sealed
            .strip_prefix(b"sealed:".as_slice())
            .map(<[u8]>::to_vec)
            .ok_or_else(|| String::from("not sealed here"))
    }

    async fn prove(&self, _: Prove) -> Result<(), String> {
        *self.proofs.lock().unwrap() += 1;
        *self.proving.lock().unwrap() = true;
        Ok(())
    }

    async fn proved(&self, _: &str) {
        let mut failing = self.failing.lock().unwrap();
        match *failing {
            0 => *self.proving.lock().unwrap() = false,
            _ => *failing -= 1,
        }
    }

    fn proving(&self, _: &str) -> bool {
        *self.proving.lock().unwrap()
    }
}

async fn bound(fake: &Fake, key: &[u8]) -> Result<(Account, AccountCredentials), Error> {
    Account::builder_with_http(Box::new(fake.clone()))
        .create(
            &NewAccount {
                contact: &[],
                terms_of_service_agreed: true,
                only_return_existing: false,
            },
            format!("{AT}/dir"),
            Some(&ExternalAccountKey::new(KEY_ID.to_owned(), key)),
        )
        .await
}

async fn again(fake: &Fake, credentials: &AccountCredentials) -> Account {
    let credentials: AccountCredentials =
        serde_json::from_value(serde_json::to_value(credentials).unwrap()).unwrap();
    Account::builder_with_http(Box::new(fake.clone()))
        .from_credentials(credentials)
        .await
        .unwrap()
}

fn directory() -> String {
    format!("{AT}/dir")
}

fn names() -> Vec<String> {
    vec![NAME.to_owned()]
}

/// The certificate is for the key the order was finalized with.
fn for_its_key(got: &Got) {
    let (_, pem) = x509_parser::pem::parse_x509_pem(got.chain.as_bytes()).unwrap();
    let leaf = pem.parse_x509().unwrap();
    let key = KeyPair::from_pem(&got.key).unwrap();
    assert_eq!(
        leaf.public_key().subject_public_key.data.as_ref(),
        key.public_key_raw()
    );
}

/// The binding's HMAC is checked by the authority: the right key makes the
/// account, a wrong one is refused.
#[tokio::test(start_paused = true)]
async fn the_account_is_bound_with_the_hmac_of_the_key_the_authority_gave() {
    let fake = Fake::new(Duration::ZERO);
    assert!(bound(&fake, &[1u8; 48]).await.is_err());
    assert_eq!(fake.authority().bound, 0);
    let _accepted = bound(&fake, &mac()).await.expect("the binding is accepted");
    assert_eq!(fake.authority().bound, 1);
}

/// An order the authority keeps processing for ten minutes is waited for:
/// one order, finalized once, and the certificate is issued for the key kept
/// with the order.
#[tokio::test(start_paused = true)]
async fn an_order_processing_for_ten_minutes_is_waited_for_and_only_one_is_made() {
    let fake = Fake::new(Duration::from_secs(600));
    let (account, _) = bound(&fake, &mac()).await.unwrap();
    let kept = Kept::default();
    let started = tokio::time::Instant::now();
    let got = see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .expect("the certificate is issued");
    assert!(started.elapsed() >= Duration::from_secs(600));
    assert_eq!(fake.authority().orders.len(), 1);
    assert_eq!(fake.authority().finalized, 1);
    let ordered = kept.ordered("own-app").expect("the order was kept");
    assert_eq!(kept.open(&ordered.key).unwrap(), got.key.as_bytes());
    for_its_key(&got);
}

/// Control restarts while the order is processing: the order kept in the
/// state is resumed, nothing is ordered or finalized again, and the
/// certificate is for the key kept before finalize.
#[tokio::test(start_paused = true)]
async fn an_order_is_resumed_after_a_restart_and_not_made_again() {
    let fake = Fake::new(Duration::from_secs(600));
    let (account, credentials) = bound(&fake, &mac()).await.unwrap();
    let kept = Arc::new(Kept::default());
    let first = {
        let (kept, fake) = (kept.clone(), fake.clone());
        tokio::spawn(async move {
            let _ = fake;
            see_through(
                &*kept,
                &account,
                &directory(),
                "own-app",
                &names(),
                Challenge::Dns01,
            )
            .await
        })
    };
    while fake.authority().finalized == 0 {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    tokio::time::sleep(Duration::from_secs(120)).await;
    first.abort();
    let _ = first.await;
    let account = again(&fake, &credentials).await;
    let got = see_through(
        &*kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .expect("the order made before the restart is issued");
    assert_eq!(fake.authority().orders.len(), 1, "no second order");
    assert_eq!(fake.authority().finalized, 1, "not finalized again");
    for_its_key(&got);
}

/// The authority says the order is invalid: the certificate fails with its
/// words, the order is forgotten, and the next try makes one new order.
#[tokio::test(start_paused = true)]
async fn an_order_the_authority_says_is_invalid_fails_and_the_next_try_makes_one_new_order() {
    let fake = Fake::new(Duration::from_secs(60));
    fake.authority().fate = Some(Fate::Invalid);
    let (account, _) = bound(&fake, &mac()).await.unwrap();
    let kept = Kept::default();
    let why = see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .err()
    .expect("an invalid order gives no certificate");
    assert_eq!(why, "the authority could not issue the certificate");
    assert!(
        kept.ordered("own-app").is_none(),
        "the dead order is forgotten"
    );
    fake.authority().fate = Some(Fate::Issued);
    let got = see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .expect("the new order is issued");
    assert_eq!(fake.authority().orders.len(), 2, "exactly one new order");
    for_its_key(&got);
}

/// An order the authority has not answered within half an hour fails the
/// certificate but is kept: the try an hour later resumes it, and no second
/// order is made while the first may still be answered.
#[tokio::test(start_paused = true)]
async fn an_order_not_answered_within_half_an_hour_is_kept_and_seen_through_at_the_next_try() {
    let fake = Fake::new(Duration::from_secs(45 * 60));
    let (account, _) = bound(&fake, &mac()).await.unwrap();
    let kept = Kept::default();
    let why = see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .err()
    .expect("not answered within half an hour");
    assert!(why.contains("half an hour"), "{why}");
    assert!(kept.ordered("own-app").is_some(), "the order is kept");
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let got = see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .expect("the same order is issued at the next try");
    assert_eq!(fake.authority().orders.len(), 1);
    assert_eq!(fake.authority().finalized, 1);
    for_its_key(&got);
}

/// An order kept of another issuer (the issuer changed since it was made) is
/// dropped without being asked of anyone: one order is made of this issuer,
/// and the certificate is issued.
#[tokio::test(start_paused = true)]
async fn an_order_kept_of_another_issuer_is_dropped_and_one_is_made_of_this_one() {
    let fake = Fake::new(Duration::from_secs(60));
    let (account, _) = bound(&fake, &mac()).await.unwrap();
    let kept = Kept::default();
    kept.order(
        "own-app",
        Some(Ordered {
            url: String::from("https://acme-staging.elsewhere.test/order/7"),
            key: Vec::new(),
            at: 0,
        }),
    )
    .await
    .unwrap();
    let got = see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .expect("issued by this issuer");
    for_its_key(&got);
    assert_eq!(
        fake.authority().orders.len(),
        1,
        "one order, of this issuer"
    );
    let ordered = kept.ordered("own-app").expect("the new order is kept");
    assert!(ordered.url.starts_with(AT), "{}", ordered.url);
}

/// The proof is taken away whatever comes of the order: one left in place
/// because taking it away failed is taken away before the order is done
/// with.
#[tokio::test(start_paused = true)]
async fn a_proof_left_in_place_is_taken_away_once_the_order_is_seen_through() {
    let fake = Fake::new(Duration::from_secs(60));
    let (account, _) = bound(&fake, &mac()).await.unwrap();
    let kept = Kept::default();
    *kept.failing.lock().unwrap() = 1;
    see_through(
        &kept,
        &account,
        &directory(),
        "own-app",
        &names(),
        Challenge::Dns01,
    )
    .await
    .expect("issued");
    assert_eq!(*kept.proofs.lock().unwrap(), 1, "proved once");
    assert!(!kept.proving("own-app"), "nothing of the proof is left");
}
