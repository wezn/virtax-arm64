use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use tonic::{Code, Status};
use virtax_cluster::configuration::Provider;
use virtax_cluster::proto::Person;
use virtax_control_api::access::{IssuerNotHttps, NoSuchAttempt, NotAdmitted, Refused};

use crate::api::{Kind, new_id};
use crate::failure;

pub use virtax_cluster::apply::ATTEMPT_LASTS;

#[derive(Debug, Deserialize)]
struct Discovered {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
}

#[derive(Debug, Deserialize)]
struct Tokens {
    id_token: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}

impl Audience {
    fn has(&self, client: &str) -> bool {
        match self {
            Self::One(one) => one == client,
            Self::Many(many) => many.iter().any(|one| one == client),
        }
    }
}

#[derive(Debug, Deserialize)]
struct Claims {
    iss: String,
    sub: String,
    aud: Audience,
    azp: Option<String>,
    exp: u64,
    nonce: Option<String>,
    email: Option<String>,
    email_verified: Option<Verified>,
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Verified {
    Flag(bool),
    Text(String),
}

impl Verified {
    fn checked(&self) -> bool {
        match self {
            Self::Flag(flag) => *flag,
            Self::Text(text) => text.eq_ignore_ascii_case("true"),
        }
    }
}

fn not_admitted(email: &str) -> Status {
    failure::failure(
        Code::PermissionDenied,
        "the provider vouches for this person, and the configuration does not let them in",
        "virtax.control.access.NotAdmitted",
        &NotAdmitted {
            email: email.to_owned(),
        },
    )
}

#[derive(Clone)]
pub struct Signing {
    /// The clients providers are asked with, or why they could not be made:
    /// then every sign-in is refused, never asked with lesser ones.
    clients: Result<Clients, String>,
}

#[derive(Clone)]
struct Clients {
    /// For a provider over https: through the proxies the environment names.
    http: reqwest::Client,
    /// For one on this host's loopback: never through a proxy, and
    /// `localhost` is this host whatever a resolver says.
    direct: reqwest::Client,
}

/// How long a connection to the sign-in provider may take to open, and how
/// long one of its answers may take whole: past either it is answered as a
/// provider that does not answer, as one that cannot be reached is.
const PROVIDER_CONNECTS: Duration = Duration::from_secs(10);
const PROVIDER_ANSWERS: Duration = Duration::from_secs(30);

fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(PROVIDER_CONNECTS)
        .timeout(PROVIDER_ANSWERS)
}

fn direct(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    let here = [
        std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0)),
        std::net::SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, 0)),
    ];
    builder
        .no_proxy()
        .resolve_to_addrs("localhost", &here)
        .resolve_to_addrs("localhost.", &here)
}

impl Default for Signing {
    fn default() -> Self {
        Self::of(client(), direct(client()))
    }
}

impl Signing {
    /// Signing with the clients these build, or, when either cannot be
    /// built, none: said once, here, and every sign-in refused.
    fn of(http: reqwest::ClientBuilder, direct: reqwest::ClientBuilder) -> Self {
        let clients = http.build().and_then(|http| {
            Ok(Clients {
                http,
                direct: direct.build()?,
            })
        });
        if let Err(error) = &clients {
            tracing::error!(%error, "control cannot make the client it asks sign-in providers with: every sign-in is refused");
        }
        Self {
            clients: clients.map_err(|error| error.to_string()),
        }
    }

    /// Signing whose client for https goes through `proxy`, as one the
    /// environment names would.
    #[cfg(test)]
    fn through(proxy: &str) -> Self {
        let proxy = || reqwest::Proxy::all(proxy).expect("a proxy");
        Self::of(client().proxy(proxy()), direct(client().proxy(proxy())))
    }

    /// The client that asks `at`.
    fn to(&self, at: &str) -> Result<&reqwest::Client, Status> {
        let clients = self.clients.as_ref().map_err(|why| {
            Status::unavailable(format!("control cannot ask the sign-in provider: {why}"))
        })?;
        Ok(match url::Url::parse(at).is_ok_and(|at| on_loopback(&at)) {
            true => &clients.direct,
            false => &clients.http,
        })
    }
}

/// The most of a provider's answer that is read: a configuration or a
/// token is a few kilobytes; one larger is a provider that answers badly.
const ANSWER_MOST: usize = 1 << 20;

/// A provider's answer read whole, ANSWER_MOST at most, as JSON: None for
/// one larger, the reading's own failure for one cut short.
async fn bounded<T: serde::de::DeserializeOwned>(
    mut answered: reqwest::Response,
) -> Result<Option<Result<T, serde_json::Error>>, reqwest::Error> {
    if answered
        .content_length()
        .is_some_and(|length| length > ANSWER_MOST as u64)
    {
        return Ok(None);
    }
    let mut body = Vec::new();
    while let Some(chunk) = answered.chunk().await? {
        if body.len() + chunk.len() > ANSWER_MOST {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(serde_json::from_slice(&body)))
}

fn refused(why: impl std::fmt::Display) -> Status {
    tracing::info!(%why, "a sign-in was refused");
    failure::failure(
        Code::InvalidArgument,
        "the provider's answer does not vouch for anyone",
        "virtax.control.access.Refused",
        &Refused {},
    )
}

pub fn no_such_attempt() -> Status {
    failure::failure(
        Code::NotFound,
        "no such sign-in is under way; it may have taken too long",
        "virtax.control.access.NoSuchAttempt",
        &NoSuchAttempt {},
    )
}

fn unreachable(why: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("the provider does not answer: {why}"))
}

/// A provider that answers what no sign-in can go through: `what` it says.
fn misanswered(what: &str) -> Status {
    tracing::warn!(
        what,
        "the sign-in provider answers what no sign-in can go through"
    );
    Status::unavailable(what.to_owned())
}

fn issuer_not_https() -> Status {
    failure::failure(
        Code::Unavailable,
        ISSUER_NOT_HTTPS,
        "virtax.control.access.IssuerNotHttps",
        &IssuerNotHttps {},
    )
}

/// Why no sign-in goes through a configured issuer that is not reached over
/// https: whoever is between this node and it could answer for anyone.
pub const ISSUER_NOT_HTTPS: &str =
    "the configured issuer is not reached over https: sign-in through it is refused";

/// Whether `at` is reached over https, or over plain http on this host's
/// loopback, where nothing is between.
fn safely_reached(at: &str) -> bool {
    let Ok(at) = url::Url::parse(at) else {
        return false;
    };
    match at.scheme() {
        "https" => at.host().is_some(),
        "http" => on_loopback(&at),
        _ => false,
    }
}

/// Whether `at` is on this host's loopback: a loopback address, or the
/// name `localhost`, which is pinned to it.
fn on_loopback(at: &url::Url) -> bool {
    match at.host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(name)) => {
            name.trim_end_matches('.').eq_ignore_ascii_case("localhost")
        }
        None => false,
    }
}

/// Whether a discovered endpoint is reached as safely as the issuer: over
/// https, or over plain http on this host's loopback only when the issuer
/// is itself there, as a provider run on this host for a test is.
fn endpoint_reached_safely(issuer: &str, endpoint: &str) -> bool {
    let (Ok(issuer), Ok(at)) = (url::Url::parse(issuer), url::Url::parse(endpoint)) else {
        return false;
    };
    match at.scheme() {
        "https" => at.host().is_some(),
        "http" => issuer.scheme() == "http" && on_loopback(&issuer) && on_loopback(&at),
        _ => false,
    }
}

/// Whether sign-in can go through `provider`'s issuer: said at the start,
/// where a configuration that names another is still started.
pub fn issuer_reached_safely(provider: &Provider) -> bool {
    safely_reached(&provider.issuer)
}

/// An issuer as it is compared: its scheme, host and port as a URL has
/// them (lowercased, a default port dropped), and its path without a
/// trailing `/`; none with a query or a fragment.
fn issuer_of(issuer: &str) -> Option<(String, String, Option<u16>, String)> {
    let at = url::Url::parse(issuer).ok()?;
    if at.query().is_some() || at.fragment().is_some() {
        return None;
    }
    Some((
        at.scheme().to_owned(),
        at.host_str()?.trim_end_matches('.').to_owned(),
        at.port(),
        at.path().trim_end_matches('/').to_owned(),
    ))
}

fn same_issuer(one: &str, other: &str) -> bool {
    issuer_of(one).is_some_and(|one| issuer_of(other).is_some_and(|other| one == other))
}

impl Signing {
    async fn discover(&self, provider: &Provider) -> Result<Discovered, Status> {
        if !issuer_reached_safely(provider) {
            return Err(issuer_not_https());
        }
        let at = format!(
            "{}/.well-known/openid-configuration",
            provider.issuer.trim_end_matches('/')
        );
        let answered = self.to(&at)?.get(&at).send().await.map_err(unreachable)?;
        if answered.status().is_redirection() {
            return Err(misanswered(
                "the provider redirects its configuration elsewhere",
            ));
        }
        let answered = answered.error_for_status().map_err(unreachable)?;
        let discovered: Discovered = bounded(answered)
            .await
            .map_err(unreachable)?
            .ok_or_else(|| {
                misanswered("the provider's configuration is larger than any configuration")
            })?
            .map_err(unreachable)?;
        if !same_issuer(&discovered.issuer, &provider.issuer) {
            return Err(misanswered(
                "the provider's configuration names another issuer than the one configured",
            ));
        }
        if !endpoint_reached_safely(&provider.issuer, &discovered.authorization_endpoint)
            || !endpoint_reached_safely(&provider.issuer, &discovered.token_endpoint)
        {
            return Err(misanswered(
                "the provider's configuration names an endpoint not reached over https",
            ));
        }
        Ok(discovered)
    }

    pub async fn begin(&self, provider: &Provider) -> Result<(String, String, String), Status> {
        let discovered = self.discover(provider).await?;
        let attempt = new_id(Kind::Attempt)?;
        let nonce = new_id(Kind::Nonce)?;
        let mut at = url::Url::parse(&discovered.authorization_endpoint).map_err(unreachable)?;
        at.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &provider.client)
            .append_pair("redirect_uri", &provider.console)
            .append_pair("scope", "openid email profile")
            .append_pair("state", &attempt)
            .append_pair("nonce", &nonce);
        Ok((attempt, at.to_string(), nonce))
    }

    pub async fn finish(
        &self,
        provider: &Provider,
        attempt: &str,
        nonce: &str,
        answer: &str,
    ) -> Result<Person, Status> {
        let answer = url::Url::parse(answer).map_err(refused)?;
        let query: BTreeMap<String, String> = answer.query_pairs().into_owned().collect();
        if query.get("state").map(String::as_str) != Some(attempt) {
            return Err(refused("the answer is for another sign-in"));
        }
        let code = query
            .get("code")
            .ok_or_else(|| refused("the answer has no code"))?;
        let discovered = self.discover(provider).await?;
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code.as_str()),
            ("redirect_uri", provider.console.as_str()),
            ("client_id", provider.client.as_str()),
        ];
        if let Some(secret) = &provider.secret {
            form.push(("client_secret", secret.expose()));
        }
        let answered = self
            .to(&discovered.token_endpoint)?
            .post(&discovered.token_endpoint)
            .form(&form)
            .send()
            .await
            .map_err(unreachable)?;
        if answered.status().is_redirection() {
            return Err(misanswered(
                "the provider redirects its token endpoint elsewhere",
            ));
        }
        let answered = answered.error_for_status().map_err(refused)?;
        let tokens: Tokens = bounded(answered)
            .await
            .map_err(|error| match error.is_timeout() {
                true => unreachable(error),
                false => refused(error),
            })?
            .ok_or_else(|| misanswered("the provider's tokens are larger than any tokens"))?
            .map_err(refused)?;
        let payload = tokens
            .id_token
            .split('.')
            .nth(1)
            .ok_or_else(|| refused("the id token is not a JWT"))?;
        let claims: Claims =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).map_err(refused)?)
                .map_err(refused)?;
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        if !same_issuer(&claims.iss, &provider.issuer)
            || !claims.aud.has(&provider.client)
            || claims
                .azp
                .as_deref()
                .is_some_and(|azp| azp != provider.client)
            || claims.exp <= now
            || claims.nonce.as_deref() != Some(nonce)
        {
            return Err(refused("the id token is not for this sign-in"));
        }
        let email = claims.email.unwrap_or_default();
        if let Some(admit) = &provider.admit {
            let checked = claims
                .email_verified
                .as_ref()
                .is_some_and(Verified::checked);
            if !checked || !admit.lets_in(&email) {
                return Err(not_admitted(&email));
            }
        }
        Ok(Person {
            id: claims.sub,
            email,
            name: claims.name,
        })
    }
}

#[cfg(test)]
mod tests;
