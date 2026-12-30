use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use instant_acme::{
    Account, AccountBuilder, AccountCredentials, AuthorizationStatus, ChallengeType, Error,
    ExternalAccountKey, Identifier, NewAccount, NewOrder, Order, OrderStatus, Problem, RetryPolicy,
};
use virtax_cluster::apply::proof_name;
use virtax_cluster::configuration::{Acme, Challenge};
use virtax_cluster::proto::{
    AcmeAccount, Certificate, CertificateOrdered, DnsProof, Http01, Noted, Ordered, Prove, Proved,
    change::Change,
};

use crate::api::Api;

const ROOT: &str = "VIRTAX_CONTROL_ACME_ROOT";
const SETTLE: Duration = Duration::from_secs(5);
const READY: RetryPolicy = RetryPolicy::new()
    .initial_delay(Duration::from_secs(2))
    .backoff(1.5)
    .timeout(Duration::from_secs(300));
/// How long an order is waited for, from when it was made, across restarts
/// and changes of leader, before the certificate is given up as failed. The
/// order is still seen through at the next try.
const SEEN_THROUGH: Duration = Duration::from_secs(30 * 60);
/// How often an order the authority is still processing is asked about.
const ASKED: Duration = Duration::from_secs(5);

pub struct Got {
    pub chain: String,
    pub key: String,
}

fn way(challenge: Challenge) -> &'static str {
    match challenge {
        Challenge::Dns01 => "DNS (dns-01)",
        Challenge::Http01 => "HTTP (http-01)",
    }
}

fn kind_said(kind: &str) -> String {
    let kind = kind.rsplit(':').next().unwrap_or(kind);
    let words = match kind {
        "rateLimited" => "too many certificates were asked for these names lately",
        "dns" => "the authority could not look the name up",
        "connection" => "the authority could not reach the name to prove it",
        "unauthorized" => "the proof was not accepted",
        "incorrectResponse" => "the answer to the proof was not the one expected",
        "caa" => "the name's CAA record does not let this authority issue for it",
        "rejectedIdentifier" => "the authority does not issue for this name",
        "malformed" => "the authority could not read what was asked",
        "serverInternal" => "the authority had a fault of its own",
        "badNonce" | "badSignatureAlgorithm" | "badPublicKey" => {
            "the authority did not accept how the request was signed"
        }
        "accountDoesNotExist" => "the authority does not know the account",
        "externalAccountRequired" => "the authority needs an external account for this",
        _ => return format!("the authority refused it ({kind})"),
    };
    String::from(words)
}

fn said(problem: &Problem) -> String {
    let mut words = problem
        .detail
        .clone()
        .or_else(|| problem.r#type.as_deref().map(kind_said))
        .unwrap_or_else(|| String::from("the authority gave no reason"));
    for sub in &problem.subproblems {
        if let Some(detail) = &sub.detail {
            words.push_str("; ");
            words.push_str(detail);
        }
    }
    words
}

fn words(error: Error) -> String {
    match error {
        Error::Api(problem) => said(&problem),
        Error::Timeout(_) => String::from("the authority did not finish in time"),
        other => format!("the authority could not be reached: {other}"),
    }
}

fn builder() -> Result<AccountBuilder, String> {
    match std::env::var_os(ROOT) {
        Some(root) => Account::builder_with_root(root),
        None => Account::builder(),
    }
    .map_err(|error| format!("cannot make an ACME client: {error}"))
}

fn binding(issuer: &Acme) -> Result<Option<ExternalAccountKey>, String> {
    let Some(account) = &issuer.account else {
        return Ok(None);
    };
    let account = account.binding()?;
    let key = binding_key(account.key.expose()).ok_or_else(|| {
        format!(
            "the account binding of issuer {} is not a key in base64",
            issuer.name.as_str()
        )
    })?;
    Ok(Some(ExternalAccountKey::new(
        account.key_id.expose().to_owned(),
        &key,
    )))
}

/// The binding's key as the authority wrote it: base64url, padded or not,
/// as ZeroSSL writes it, or standard base64.
fn binding_key(text: &str) -> Option<Vec<u8>> {
    let text = text.trim();
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text.trim_end_matches('='))
        .or_else(|_| base64::engine::general_purpose::STANDARD.decode(text))
        .ok()
}

#[cfg(test)]
mod binding_tests;

static ACCOUNTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn account(api: &Api, issuer: &Acme) -> Result<Account, String> {
    let _one_at_a_time = ACCOUNTS.lock().await;
    let kept = api
        .state()
        .table::<virtax_cluster::state::Accounts>()
        .get(&issuer.name.to_string())
        .filter(|account| account.directory == issuer.directory)
        .cloned();
    if let Some(kept) = kept {
        let plain = api
            .open(&kept.credentials)
            .map_err(|status| status.message().to_owned())?;
        let credentials: AccountCredentials = serde_json::from_slice(&plain)
            .map_err(|error| format!("the kept ACME account cannot be read: {error}"))?;
        return builder()?
            .from_credentials(credentials)
            .await
            .map_err(words);
    }
    let contact = issuer.email.as_ref().map(|email| format!("mailto:{email}"));
    let contacts: Vec<&str> = contact.iter().map(String::as_str).collect();
    let (account, credentials) = builder()?
        .create(
            &NewAccount {
                contact: &contacts,
                terms_of_service_agreed: true,
                only_return_existing: false,
            },
            issuer.directory.clone(),
            binding(issuer)?.as_ref(),
        )
        .await
        .map_err(words)?;
    let plain = serde_json::to_vec(&credentials)
        .map_err(|error| format!("the ACME account cannot be kept: {error}"))?;
    let sealed = api
        .seal(&plain)
        .map_err(|status| status.message().to_owned())?;
    api.propose::<Noted>(Change::AcmeAccount(AcmeAccount {
        issuer: issuer.name.as_str().to_owned(),
        directory: issuer.directory.clone(),
        credentials: sealed,
    }))
    .await
    .map_err(|status| format!("the ACME account is not recorded: {}", status.message()))?;
    tracing::info!(issuer = issuer.name.as_str(), "made the ACME account");
    Ok(account)
}

fn kind(challenge: Challenge) -> ChallengeType {
    match challenge {
        Challenge::Http01 => ChallengeType::Http01,
        Challenge::Dns01 => ChallengeType::Dns01,
    }
}

async fn proofs(order: &mut Order, challenge: Challenge) -> Result<Prove, String> {
    let mut prove = Prove::default();
    let mut authorizations = order.authorizations();
    while let Some(found) = authorizations.next().await {
        let mut authorization = found.map_err(words)?;
        match authorization.status {
            AuthorizationStatus::Pending => {}
            AuthorizationStatus::Valid => continue,
            AuthorizationStatus::Invalid => {
                return Err(String::from(
                    "the authority refused to let the name be proven",
                ));
            }
            AuthorizationStatus::Expired => {
                return Err(String::from(
                    "the authority's leave to prove the name ran out",
                ));
            }
            AuthorizationStatus::Revoked | AuthorizationStatus::Deactivated => {
                return Err(String::from(
                    "the authority took back its leave to prove the name",
                ));
            }
        }
        let Some(handle) = authorization.challenge(kind(challenge)) else {
            return Err(format!(
                "the authority does not let names be proven over {}",
                way(challenge)
            ));
        };
        let name = handle.identifier().to_string();
        let answer = handle.key_authorization();
        match challenge {
            Challenge::Dns01 => prove.dns.push(DnsProof {
                name: proof_name(&name),
                value: answer.dns_value(),
            }),
            Challenge::Http01 => prove.http.push(Http01 {
                token: handle.token.clone(),
                answer: answer.as_str().to_owned(),
                hostname: name,
                certificate: String::new(),
            }),
        }
    }
    Ok(prove)
}

async fn why_invalid(order: &mut Order) -> String {
    let mut found = Vec::new();
    let mut authorizations = order.authorizations();
    while let Some(Ok(authorization)) = authorizations.next().await {
        for challenge in &authorization.challenges {
            if let Some(problem) = &challenge.error {
                found.push(said(problem));
            }
        }
    }
    match found.is_empty() {
        true => String::from("the authority refused the order without saying why"),
        false => found.join("; "),
    }
}

/// What the order logic needs of the cluster: the order kept with a
/// certificate in the agreed state, the kek, and the proofs put in place.
pub trait Keeper: Sync {
    fn ordered(&self, certificate: &str) -> Option<Ordered>;
    fn order(
        &self,
        certificate: &str,
        ordered: Option<Ordered>,
    ) -> impl Future<Output = Result<(), String>> + Send;
    fn seal(&self, plain: &[u8]) -> Result<Vec<u8>, String>;
    fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, String>;
    fn prove(&self, prove: Prove) -> impl Future<Output = Result<(), String>> + Send;
    fn proved(&self, certificate: &str) -> impl Future<Output = ()> + Send;
    /// Whether anything of the certificate's proving is still in place.
    fn proving(&self, certificate: &str) -> bool;
}

impl Keeper for Api {
    fn ordered(&self, certificate: &str) -> Option<Ordered> {
        self.state()
            .table::<virtax_cluster::state::Certificates>()
            .get(&certificate.to_owned())
            .and_then(|kept| kept.ordered.clone())
    }

    async fn order(&self, certificate: &str, ordered: Option<Ordered>) -> Result<(), String> {
        let ordered = ordered.unwrap_or_default();
        self.propose::<Certificate>(Change::CertificateOrdered(CertificateOrdered {
            certificate: certificate.to_owned(),
            url: ordered.url,
            key: ordered.key,
            at: ordered.at,
        }))
        .await
        .map(|_| ())
        .map_err(|status| format!("the order is not recorded: {}", status.message()))
    }

    fn seal(&self, plain: &[u8]) -> Result<Vec<u8>, String> {
        Api::seal(self, plain).map_err(|status| status.message().to_owned())
    }

    fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, String> {
        Api::open(self, sealed).map_err(|status| status.message().to_owned())
    }

    async fn prove(&self, prove: Prove) -> Result<(), String> {
        self.propose::<Certificate>(Change::Prove(prove))
            .await
            .map(|_| ())
            .map_err(|status| format!("the proof cannot be put in place: {}", status.message()))
    }

    async fn proved(&self, certificate: &str) {
        if let Err(status) = self
            .propose::<Certificate>(Change::Proved(Proved {
                certificate: certificate.to_owned(),
            }))
            .await
        {
            tracing::warn!(%status, certificate, "the proof is left in place");
        }
    }

    fn proving(&self, certificate: &str) -> bool {
        virtax_cluster::apply::proving_left(&self.state(), certificate)
    }
}

/// The scheme and authority of `url` ("https://host:port"), lowercased.
fn origin(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    (!authority.is_empty()).then(|| format!("{scheme}://{authority}").to_ascii_lowercase())
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        })
}

/// How long ago, by the wall clock, an order made at `at` was made.
fn since(at: i64) -> Duration {
    Duration::from_secs(u64::try_from(now().saturating_sub(at)).unwrap_or(0))
}

async fn ready(order: &mut Order, challenge: Challenge) -> Result<(), String> {
    let mut authorizations = order.authorizations();
    while let Some(found) = authorizations.next().await {
        let mut authorization = found.map_err(words)?;
        if authorization.status != AuthorizationStatus::Pending {
            continue;
        }
        if let Some(mut handle) = authorization.challenge(kind(challenge)) {
            handle.set_ready().await.map_err(words)?;
        }
    }
    match order.poll_ready(&READY).await.map_err(words)? {
        OrderStatus::Ready => Ok(()),
        OrderStatus::Invalid => Err(why_invalid(order).await),
        _ => Err(String::from("the authority did not get the order ready")),
    }
}

/// Finalizes the order with the certificate's key, made and kept with the
/// order in the agreed state first, or the one kept already: a key that only
/// this program held would be lost with it, and the order with it.
async fn finalize<K: Keeper>(
    keeper: &K,
    order: &mut Order,
    ordered: &mut Ordered,
    certificate: &str,
    hostnames: &[String],
) -> Result<String, String> {
    let key = match ordered.key.is_empty() {
        true => {
            let key = rcgen::KeyPair::generate()
                .map_err(|error| format!("cannot make the certificate's key: {error}"))?
                .serialize_pem();
            ordered.key = keeper.seal(key.as_bytes())?;
            keeper.order(certificate, Some(ordered.clone())).await?;
            key
        }
        false => String::from_utf8(keeper.open(&ordered.key)?)
            .map_err(|_| String::from("the order's kept key cannot be read"))?,
    };
    let pair = rcgen::KeyPair::from_pem(&key)
        .map_err(|error| format!("the order's key cannot be used: {error}"))?;
    let mut params = rcgen::CertificateParams::new(hostnames.to_vec())
        .map_err(|error| format!("cannot ask for the certificate: {error}"))?;
    params.distinguished_name = rcgen::DistinguishedName::new();
    let request = params
        .serialize_request(&pair)
        .map_err(|error| format!("cannot ask for the certificate: {error}"))?;
    order.finalize_csr(request.der()).await.map_err(words)?;
    Ok(key)
}

/// Waits for a finalized order until half an hour after it was made: the
/// certificate once the authority issues it; a failure that forgets the
/// order when the authority says it is invalid; and one that keeps it when
/// the authority has not answered yet.
async fn issued<K: Keeper>(
    keeper: &K,
    order: &mut Order,
    ordered: &Ordered,
    certificate: &str,
    key: String,
) -> Result<Got, String> {
    let deadline = tokio::time::Instant::now() + SEEN_THROUGH.saturating_sub(since(ordered.at));
    loop {
        let state = order.refresh().await.map_err(words)?;
        match state.status {
            OrderStatus::Valid => {
                let chain = order
                    .certificate()
                    .await
                    .map_err(words)?
                    .ok_or_else(|| String::from("the authority gave no certificate"))?;
                return Ok(Got { chain, key });
            }
            OrderStatus::Invalid => {
                let why = match &state.error {
                    Some(problem) => said(problem),
                    None => why_invalid(order).await,
                };
                keeper.order(certificate, None).await?;
                return Err(why);
            }
            OrderStatus::Pending | OrderStatus::Ready | OrderStatus::Processing => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(String::from(
                "the authority did not issue it within half an hour of its order; the order is seen through at the next try",
            ));
        }
        tokio::time::sleep(ASKED).await;
    }
}

/// Sees a certificate's order through, of the issuer whose directory is
/// `directory`: the order kept with it, resumed where the authority has it,
/// or a new one, recorded before anything else is asked of it. A second
/// order is made only once the authority has said the first is invalid or
/// no longer has it, or the order kept is another issuer's (its address is
/// not of the issuer's own), which is dropped without being asked. Whatever
/// comes of it, nothing of its proving is left in place after.
pub async fn see_through<K: Keeper>(
    keeper: &K,
    account: &Account,
    directory: &str,
    certificate: &str,
    hostnames: &[String],
    challenge: Challenge,
) -> Result<Got, String> {
    let got = seen_through(
        keeper,
        account,
        directory,
        certificate,
        hostnames,
        challenge,
    )
    .await;
    if keeper.proving(certificate) {
        keeper.proved(certificate).await;
    }
    got
}

async fn seen_through<K: Keeper>(
    keeper: &K,
    account: &Account,
    directory: &str,
    certificate: &str,
    hostnames: &[String],
    challenge: Challenge,
) -> Result<Got, String> {
    let kept = match keeper.ordered(certificate) {
        Some(ordered)
            if origin(&ordered.url).is_none() || origin(&ordered.url) != origin(directory) =>
        {
            tracing::info!(
                certificate,
                order = ordered.url,
                "the order kept is another issuer's: it is dropped, and one is made of this one"
            );
            keeper.order(certificate, None).await?;
            None
        }
        kept => kept,
    };
    let (mut order, mut ordered) = match kept {
        Some(ordered) => match account.order(ordered.url.clone()).await {
            Ok(order) => {
                tracing::info!(
                    certificate,
                    order = ordered.url,
                    "the order made earlier is seen through"
                );
                (order, ordered)
            }
            Err(Error::Api(problem)) => {
                keeper.order(certificate, None).await?;
                return Err(format!(
                    "the authority no longer has the order made earlier: {}",
                    said(&problem)
                ));
            }
            Err(other) => return Err(words(other)),
        },
        None => {
            let identifiers: Vec<Identifier> = hostnames
                .iter()
                .map(|name| Identifier::Dns(name.clone()))
                .collect();
            let order = account
                .new_order(&NewOrder::new(&identifiers))
                .await
                .map_err(words)?;
            let ordered = Ordered {
                url: order.url().to_owned(),
                key: Vec::new(),
                at: now(),
            };
            keeper.order(certificate, Some(ordered.clone())).await?;
            (order, ordered)
        }
    };
    let status = order.state().status;
    let key = match status {
        OrderStatus::Pending => {
            let mut prove = proofs(&mut order, challenge).await?;
            let proving = !prove.dns.is_empty() || !prove.http.is_empty();
            if proving {
                prove.certificate = certificate.to_owned();
                keeper.prove(prove).await?;
                tokio::time::sleep(SETTLE).await;
            }
            let readied = ready(&mut order, challenge).await;
            if proving {
                keeper.proved(certificate).await;
            }
            if let Err(why) = readied {
                if order.state().status == OrderStatus::Invalid {
                    keeper.order(certificate, None).await?;
                }
                return Err(why);
            }
            finalize(keeper, &mut order, &mut ordered, certificate, hostnames).await?
        }
        OrderStatus::Ready => {
            finalize(keeper, &mut order, &mut ordered, certificate, hostnames).await?
        }
        OrderStatus::Processing | OrderStatus::Valid if ordered.key.is_empty() => {
            keeper.order(certificate, None).await?;
            return Err(String::from(
                "the authority has the order finalized with a key that was not kept",
            ));
        }
        OrderStatus::Processing | OrderStatus::Valid => {
            String::from_utf8(keeper.open(&ordered.key)?)
                .map_err(|_| String::from("the order's kept key cannot be read"))?
        }
        OrderStatus::Invalid => {
            let why = match order.state().error.clone() {
                Some(problem) => said(&problem),
                None => why_invalid(&mut order).await,
            };
            keeper.order(certificate, None).await?;
            return Err(why);
        }
    };
    issued(keeper, &mut order, &ordered, certificate, key).await
}

pub async fn obtain(
    api: &Api,
    issuer: &Acme,
    certificate: &str,
    hostnames: &[String],
    challenge: Challenge,
) -> Result<Got, String> {
    let account = account(api, issuer).await?;
    see_through(
        api,
        &account,
        &issuer.directory,
        certificate,
        hostnames,
        challenge,
    )
    .await
}

#[cfg(test)]
mod order_tests;

#[cfg(test)]
mod words_tests {
    use super::*;

    #[test]
    fn what_the_authority_says_is_given_in_words_and_never_as_its_inner_form() {
        assert_eq!(
            kind_said("urn:ietf:params:acme:error:rateLimited"),
            "too many certificates were asked for these names lately"
        );
        assert_eq!(
            kind_said("urn:ietf:params:acme:error:dns"),
            "the authority could not look the name up"
        );
        assert_eq!(
            kind_said("urn:ietf:params:acme:error:somethingNew"),
            "the authority refused it (somethingNew)"
        );
        assert_eq!(way(Challenge::Dns01), "DNS (dns-01)");
        assert!(!kind_said("urn:ietf:params:acme:error:caa").contains("urn:"));
    }
}
