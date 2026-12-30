//! A sign-in is vouched for only by the configured issuer, reached over
//! https or on this host's loopback, and only for this client.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use tonic::Code;

use super::{ISSUER_NOT_HTTPS, Signing, client, direct, endpoint_reached_safely, same_issuer};

const CLIENT: &str = "virtax";

/// What a provider answers: its discovery, and the claims of its id token.
#[derive(Clone, Default)]
struct Answers {
    at: String,
    issuer: String,
    token_endpoint: Option<String>,
    iss: Option<String>,
    azp: Option<String>,
    redirect_to: Option<String>,
    nonce: Arc<Mutex<String>>,
    /// Bytes of nothing a provider adds to its configuration, and to its
    /// tokens.
    configuration_padding: usize,
    tokens_padding: usize,
    /// The configuration sent as a stream with no length said: so many
    /// bytes of it, or none for one that never ends.
    configuration_streamed: Option<Option<usize>>,
}

async fn discovery(State(answers): State<Answers>) -> Response {
    if let Some(bytes) = answers.configuration_streamed {
        const CHUNK: usize = 64 << 10;
        let chunks = bytes.map_or(usize::MAX, |bytes| bytes.div_ceil(CHUNK));
        let stream = tokio_stream::iter(
            (0..chunks)
                .map(|_| Ok::<_, std::convert::Infallible>(bytes::Bytes::from(vec![b' '; CHUNK]))),
        );
        return axum::body::Body::from_stream(stream).into_response();
    }
    if let Some(to) = &answers.redirect_to {
        return Redirect::temporary(&format!("{to}/.well-known/openid-configuration"))
            .into_response();
    }
    Json(serde_json::json!({
        "issuer": answers.issuer,
        "authorization_endpoint": format!("{}/authorize", answers.at),
        "token_endpoint": answers.token_endpoint.clone().unwrap_or_else(|| format!("{}/token", answers.at)),
        "padding": "x".repeat(answers.configuration_padding),
    }))
    .into_response()
}

async fn token(State(answers): State<Answers>) -> Json<serde_json::Value> {
    let nonce = answers.nonce.lock().expect("not poisoned").clone();
    let mut claims = serde_json::json!({
        "iss": answers.iss.clone().unwrap_or_else(|| answers.issuer.clone()),
        "sub": "person-1",
        "aud": CLIENT,
        "exp": 4_000_000_000_u64,
        "nonce": nonce,
        "email": "ada@virtax.test",
    });
    if let Some(azp) = &answers.azp {
        claims["azp"] = serde_json::json!(azp);
    }
    let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
    Json(serde_json::json!({
        "id_token": format!("e30.{payload}.c2ln"),
        "padding": "x".repeat(answers.tokens_padding),
    }))
}

/// A provider on this host's loopback: its address, and what it answers,
/// `answer` given that address.
async fn provider(answer: impl FnOnce(&str) -> Answers) -> (String, Answers) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let at = format!("http://{}", listener.local_addr().expect("its address"));
    let answers = Answers {
        at: at.clone(),
        ..answer(&at)
    };
    let router = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/token", post(token))
        .with_state(answers.clone());
    tokio::spawn(async move { axum::serve(listener, router).await });
    (at, answers)
}

/// Signing as a control node has it, its crypto provider installed.
fn signing() -> Signing {
    let _ = rustls::crypto::ring::default_provider().install_default();
    Signing::default()
}

fn configured(issuer: &str) -> virtax_cluster::configuration::Provider {
    toml::from_str(&format!(
        "issuer = \"{issuer}\"\nclient = \"{CLIENT}\"\nconsole = \"https://console.virtax.test\""
    ))
    .expect("the provider reads")
}

/// A sign-in through the issuer at `issuer`, begun and finished.
async fn signed_in(
    issuer: &str,
    answers: &Answers,
) -> Result<virtax_cluster::proto::Person, tonic::Status> {
    signed_in_by(&signing(), issuer, answers).await
}

async fn signed_in_by(
    signing: &Signing,
    issuer: &str,
    answers: &Answers,
) -> Result<virtax_cluster::proto::Person, tonic::Status> {
    let provider = configured(issuer);
    let (attempt, _, nonce) = signing.begin(&provider).await?;
    *answers.nonce.lock().expect("not poisoned") = nonce.clone();
    signing
        .finish(
            &provider,
            &attempt,
            &nonce,
            &format!("https://console.virtax.test/?state={attempt}&code=c"),
        )
        .await
}

#[tokio::test]
async fn the_configured_issuer_vouches_for_whom_it_names() {
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        ..Default::default()
    })
    .await;
    let person = signed_in(&at, &answers).await.expect("signed in");
    assert_eq!(person.id, "person-1");
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        azp: Some(String::from(CLIENT)),
        ..Default::default()
    })
    .await;
    signed_in(&at, &answers)
        .await
        .expect("signed in, the token's party being this client");
}

#[tokio::test]
async fn a_configuration_that_names_another_issuer_vouches_for_no_one() {
    let (at, answers) = provider(|_| Answers {
        issuer: String::from("https://accounts.elsewhere.test"),
        ..Default::default()
    })
    .await;
    let refused = signed_in(&at, &answers).await.expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable);
    assert_eq!(
        refused.message(),
        "the provider's configuration names another issuer than the one configured"
    );
}

#[tokio::test]
async fn a_token_from_another_issuer_or_for_another_party_vouches_for_no_one() {
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        iss: Some(String::from("https://accounts.elsewhere.test")),
        ..Default::default()
    })
    .await;
    assert!(signed_in(&at, &answers).await.is_err());
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        azp: Some(String::from("another-client")),
        ..Default::default()
    })
    .await;
    assert!(signed_in(&at, &answers).await.is_err());
}

#[tokio::test]
async fn a_configuration_found_elsewhere_than_the_issuer_is_not_followed() {
    let nonce = Arc::new(Mutex::new(String::new()));
    let (elsewhere, _) = provider(|at| Answers {
        issuer: at.to_owned(),
        nonce: Arc::clone(&nonce),
        ..Default::default()
    })
    .await;
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        redirect_to: Some(elsewhere.clone()),
        nonce,
        ..Default::default()
    })
    .await;
    let refused = signed_in(&at, &answers).await.expect_err("refused");
    assert_eq!(
        refused.message(),
        "the provider redirects its configuration elsewhere"
    );
}

#[tokio::test]
async fn an_endpoint_not_reached_over_https_is_not_asked() {
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        token_endpoint: Some(String::from("http://192.0.2.7/token")),
        ..Default::default()
    })
    .await;
    let _ = answers;
    assert!(
        signing().begin(&configured(&at)).await.is_err(),
        "no sign-in is begun with a provider that names such an endpoint"
    );
}

#[tokio::test]
async fn an_issuer_not_reached_over_https_is_refused_at_once_saying_so() {
    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        signing().begin(&configured("http://192.0.2.7")),
    )
    .await
    .expect("refused at once, nothing asked of it")
    .expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable);
    assert_eq!(refused.message(), ISSUER_NOT_HTTPS);
    assert_eq!(
        crate::failure::detail_name(&refused).as_deref(),
        Some("virtax.control.access.IssuerNotHttps")
    );
    for issuer in [
        "http://localhost.example.com",
        "ftp://127.0.0.1",
        "http://10.0.0.1",
    ] {
        let refused = signing()
            .begin(&configured(issuer))
            .await
            .expect_err("refused");
        assert_eq!(refused.message(), ISSUER_NOT_HTTPS, "{issuer}");
    }
}

#[test]
fn an_issuer_is_the_same_whatever_the_case_of_its_host_its_default_port_or_a_last_slash() {
    for (one, other) in [
        ("https://Accounts.Google.com", "https://accounts.google.com"),
        (
            "https://kc.example.com:443/realms/x",
            "https://kc.example.com/realms/x/",
        ),
        (
            "HTTPS://kc.example.com/realms/x/",
            "https://kc.example.com/realms/x",
        ),
        ("http://localhost.:8080/", "http://localhost:8080"),
    ] {
        assert!(same_issuer(one, other), "{one} and {other}");
    }
    for (one, other) in [
        (
            "https://kc.example.com/realms/X",
            "https://kc.example.com/realms/x",
        ),
        (
            "https://kc.example.com:8443/realms/x",
            "https://kc.example.com/realms/x",
        ),
        (
            "http://kc.example.com/realms/x",
            "https://kc.example.com/realms/x",
        ),
        (
            "https://kc.example.com/realms/x?tenant=a",
            "https://kc.example.com/realms/x?tenant=a",
        ),
        (
            "https://accounts.google.com",
            "https://accounts.google.com.evil.test",
        ),
    ] {
        assert!(!same_issuer(one, other), "{one} and {other}");
    }
}

/// A provider on loopback named as the configuration names it: its
/// configuration says `issuer`, where `issuer` is made of its address.
async fn named(issuer: impl Fn(&str) -> String) -> (String, Answers) {
    let (at, answers) = provider(|at| Answers {
        issuer: issuer(at),
        ..Default::default()
    })
    .await;
    (issuer(&at), answers)
}

#[tokio::test]
async fn a_provider_on_localhost_by_name_vouches_as_on_its_address() {
    for name in ["localhost", "LocalHost", "localhost."] {
        let (issuer, answers) = named(|at| at.replace("127.0.0.1", name)).await;
        signed_in(&issuer, &answers)
            .await
            .unwrap_or_else(|refused| panic!("{issuer}: {refused:?}"));
    }
}

#[tokio::test]
async fn a_configured_issuer_written_otherwise_than_the_provider_writes_it_vouches() {
    let (issuer, answers) = named(|at| at.replace("127.0.0.1", "localhost")).await;
    let written = format!(
        "{}/",
        issuer.replace("http://localhost", "HTTP://LocalHost")
    );
    signed_in(&written, &answers)
        .await
        .unwrap_or_else(|refused| panic!("{written}: {refused:?}"));
}

/// A proxy that takes every connection, counts it and answers nothing.
async fn proxy() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let at = format!("http://{}", listener.local_addr().expect("its address"));
    let taken = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&taken);
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((connection, _)) = listener.accept().await {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            open.push(connection);
        }
    });
    (at, taken)
}

#[tokio::test]
async fn a_provider_on_loopback_is_asked_past_any_proxy() {
    let (through, taken) = proxy().await;
    let signing = {
        let _ = rustls::crypto::ring::default_provider().install_default();
        Signing::through(&through)
    };
    for name in ["127.0.0.1", "localhost"] {
        let (issuer, answers) = named(|at| at.replace("127.0.0.1", name)).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            signed_in_by(&signing, &issuer, &answers),
        )
        .await
        .expect("answered by the provider, not held at the proxy")
        .unwrap_or_else(|refused| panic!("{issuer}: {refused:?}"));
    }
    assert_eq!(
        taken.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "nothing went to the proxy"
    );
}

/// An endpoint is reached as safely as the issuer: an https issuer's are
/// https; plain http on the loopback only for an issuer itself there.
#[test]
fn an_endpoint_is_reached_as_safely_as_its_issuer() {
    for (issuer, endpoint, reached) in [
        (
            "https://accounts.virtax.test",
            "https://accounts.virtax.test/token",
            true,
        ),
        (
            "https://accounts.virtax.test",
            "http://127.0.0.1:8080/token",
            false,
        ),
        (
            "https://accounts.virtax.test",
            "http://localhost/token",
            false,
        ),
        ("https://accounts.virtax.test", "http://[::1]/token", false),
        ("http://127.0.0.1:8080", "http://127.0.0.1:8080/token", true),
        ("http://localhost:8080", "http://127.0.0.1:9090/token", true),
        (
            "http://127.0.0.1:8080",
            "https://accounts.virtax.test/token",
            true,
        ),
        ("http://127.0.0.1:8080", "http://192.0.2.7/token", false),
        (
            "https://accounts.virtax.test",
            "ftp://accounts.virtax.test/token",
            false,
        ),
    ] {
        assert_eq!(
            endpoint_reached_safely(issuer, endpoint),
            reached,
            "{issuer} {endpoint}"
        );
    }
}

/// A provider's configuration or tokens larger than any are refused as a
/// provider that answers badly, never read whole.
#[tokio::test]
async fn an_answer_larger_than_any_is_not_read_whole() {
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        configuration_padding: 2 << 20,
        ..Answers::default()
    })
    .await;
    let refused = signed_in(&at, &answers).await.expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert!(refused.message().contains("larger than"), "{refused:?}");

    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        tokens_padding: 2 << 20,
        ..Answers::default()
    })
    .await;
    let refused = signed_in(&at, &answers).await.expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert!(refused.message().contains("larger than"), "{refused:?}");

    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        configuration_padding: 512 << 10,
        tokens_padding: 512 << 10,
        ..Answers::default()
    })
    .await;
    signed_in(&at, &answers)
        .await
        .expect("answers within the bound vouch");
}

/// Clients that cannot be made sign nobody in: no sign-in is asked with
/// lesser ones (no timeouts, redirects followed).
#[tokio::test]
async fn clients_that_cannot_be_made_sign_nobody_in() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (at, answers) = provider(|at| Answers {
        issuer: at.to_owned(),
        ..Answers::default()
    })
    .await;
    let unmade = Signing::of(client(), direct(client()).use_preconfigured_tls(()));
    let refused = signed_in_by(&unmade, &at, &answers)
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert!(
        refused
            .message()
            .contains("control cannot ask the sign-in provider"),
        "{refused:?}"
    );
}

/// A configuration streamed with no length said is read only up to the
/// bound: one of 2 MiB is refused, and so is one that never ends, which
/// could not be held whole.
#[tokio::test]
async fn a_streamed_answer_larger_than_any_is_refused_at_the_bound() {
    for streamed in [Some(2 << 20), None] {
        let (at, _) = provider(|at| Answers {
            issuer: at.to_owned(),
            configuration_streamed: Some(streamed),
            ..Answers::default()
        })
        .await;
        let refused = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            signing().begin(&configured(&at)),
        )
        .await
        .expect("refused at the bound, not read on")
        .expect_err("refused");
        assert_eq!(
            refused.code(),
            Code::Unavailable,
            "{streamed:?}: {refused:?}"
        );
        assert!(
            refused.message().contains("larger than"),
            "{streamed:?}: {refused:?}"
        );
    }
}
