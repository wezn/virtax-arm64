mod common;

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Form, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use tonic::Code;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use virtax_control_api::PORT;
use virtax_control_api::access::access_client::AccessClient;
use virtax_control_api::access::{self, me_answer};
use virtax_control_api::cluster::{self, cluster_client::ClusterClient};
use virtax_control_api::network;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::proof::Proof;
use virtax_program::testing::{Running, loopback, tcp};

const CLIENT: &str = "virtax";
const CONSOLE: &str = "https://console.virtax.test";

#[derive(Clone, Default)]
struct Provider {
    issuer: String,
    nonces: Arc<Mutex<HashMap<String, String>>>,
    people: Arc<Mutex<HashMap<String, (String, serde_json::Value)>>>,
    subjects: Arc<Mutex<HashMap<String, String>>>,
}

async fn discovery(State(provider): State<Provider>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "issuer": provider.issuer,
        "authorization_endpoint": format!("{}/authorize", provider.issuer),
        "token_endpoint": format!("{}/token", provider.issuer),
    }))
}

async fn token(
    State(provider): State<Provider>,
    Form(form): Form<HashMap<String, String>>,
) -> Json<serde_json::Value> {
    let code = form.get("code").cloned().unwrap_or_default();
    let nonce = provider
        .nonces
        .lock()
        .expect("the provider's nonces are not poisoned")
        .get(&code)
        .cloned()
        .unwrap_or_default();
    let (email, verified) = provider
        .people
        .lock()
        .expect("the provider's people are not poisoned")
        .get(&code)
        .cloned()
        .unwrap_or_else(|| (String::from("ada@virtax.test"), serde_json::Value::Null));
    let subject = provider
        .subjects
        .lock()
        .expect("the provider's subjects are not poisoned")
        .get(&code)
        .cloned()
        .unwrap_or_else(|| String::from("person-1"));
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time runs forward")
        .as_secs()
        + 300;
    let claims = serde_json::json!({
        "iss": provider.issuer,
        "sub": subject,
        "aud": CLIENT,
        "exp": exp,
        "nonce": nonce,
        "email": email,
        "email_verified": verified,
        "name": "Ada",
    });
    let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
    Json(serde_json::json!({
        "id_token": format!("e30.{payload}.c2ln"),
        "access_token": "a",
        "token_type": "Bearer",
    }))
}

type Proven = InterceptedService<Channel, Proof>;

fn access(api: &Channel, proof: &str) -> AccessClient<Proven> {
    AccessClient::with_interceptor(api.clone(), Proof::new(proof).expect("a proof travels"))
}

fn networks(api: &Channel, proof: &str) -> NetworkClient<Proven> {
    NetworkClient::with_interceptor(api.clone(), Proof::new(proof).expect("a proof travels"))
}

#[tokio::test]
async fn a_person_signs_in_makes_a_key_pairs_a_program_and_nothing_is_open_without_proof() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let provider_at = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
        let listener = tokio::net::TcpListener::bind(provider_at).await.unwrap();
        let provider = Provider {
            issuer: format!("http://{}", listener.local_addr().unwrap()),
            nonces: Arc::default(),
            people: Arc::default(),
            subjects: Arc::default(),
        };
        let routes = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/token", post(token))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });

        let config = directory.path().join("control.toml");
        std::fs::write(
            &config,
            format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "{address}" }}]
                kek = "kek"
                node_key = "node-key"

                [common.sign_in]
                issuer = "{issuer}"
                client = "{CLIENT}"
                console = "{CONSOLE}"

                [own]
                name = "ctl-0"
                at = "{address}"
                listen = "{address}"
                keep = "{keep}"
                "#,
                issuer = provider.issuer,
                keep = directory.path().join("keep").display()
            ),
        )
        .unwrap();
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;

        let unproven = NetworkClient::new(api.clone())
            .list(network::ListRequest::default())
            .await
            .unwrap_err();
        assert_eq!(unproven.code(), Code::PermissionDenied);
        let wrong = networks(&api, "vxs-wrong")
            .list(network::ListRequest::default())
            .await
            .unwrap_err();
        assert_eq!(wrong.code(), Code::PermissionDenied);

        let mut cluster = ClusterClient::new(api.clone());
        let mut leaders = cluster
            .leadership(cluster::LeadershipRequest {})
            .await
            .expect("which control node leads is told without proof")
            .into_inner();
        let first = tokio::time::timeout(std::time::Duration::from_secs(60), leaders.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first.leader.unwrap().name, "ctl-0");
        let nodes = cluster.nodes(cluster::NodesRequest {}).await.unwrap_err();
        assert_eq!(nodes.code(), Code::PermissionDenied);

        let mut open = AccessClient::new(api.clone());
        let issuer = open
            .provider(access::ProviderRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(issuer.issuer, provider.issuer);
        let begun = loop {
            match open.begin(access::BeginRequest {}).await {
                Ok(begun) => break begun.into_inner(),
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(status) => panic!("begin failed: {status}"),
            }
        };
        let at = url::Url::parse(&begun.at).unwrap();
        let asked: HashMap<String, String> = at.query_pairs().into_owned().collect();
        assert_eq!(asked["client_id"], CLIENT);
        assert_eq!(asked["redirect_uri"], CONSOLE);
        assert_eq!(asked["state"], begun.attempt);
        provider
            .nonces
            .lock()
            .unwrap()
            .insert("code-1".to_owned(), asked["nonce"].clone());
        let session = open
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code=code-1&state={}", begun.attempt),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(session.person.as_ref().unwrap().email, "ada@virtax.test");
        let again = open
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code=code-1&state={}", begun.attempt),
            })
            .await
            .unwrap_err();
        assert_eq!(again.code(), Code::NotFound);

        let mut signed_in = access(&api, &session.token);
        let me = signed_in
            .me(access::MeRequest {})
            .await
            .unwrap()
            .into_inner();
        let person = me.person.unwrap();
        assert_eq!(person.id, "person-1");
        assert_eq!(
            person.email, "ada@virtax.test",
            "who the caller is comes from the session it signed in with"
        );
        assert_eq!(me.with, Some(me_answer::With::Session(true)));

        let not_given = |field: &str, refused: tonic::Status| {
            assert_eq!(
                refused.code(),
                Code::InvalidArgument,
                "{field}: {refused:?}"
            );
            assert_eq!(refused.message(), format!("the request leaves out {field}"));
            let detail: virtax_machine::refused::NotGiven =
                virtax_program::failure_detail(&refused, "virtax.NotGiven")
                    .expect("the refusal names the field");
            assert_eq!(detail.field, field);
        };
        not_given(
            "code",
            signed_in
                .pairing(access::PairingRequest::default())
                .await
                .unwrap_err(),
        );
        not_given(
            "code",
            signed_in
                .approve(access::ApproveRequest::default())
                .await
                .unwrap_err(),
        );
        not_given(
            "key",
            signed_in
                .update_key(access::UpdateKeyRequest::default())
                .await
                .unwrap_err(),
        );
        not_given(
            "key",
            signed_in
                .revoke_key(access::RevokeKeyRequest::default())
                .await
                .unwrap_err(),
        );

        let made = signed_in
            .create_key(access::CreateKeyRequest::default())
            .await
            .unwrap()
            .into_inner();
        let key = made.key.unwrap();
        let long = || {
            Some(virtax_machine::proto::Described {
                name: Some("n".repeat(129)),
                labels: None,
                tags: None,
            })
        };
        for refused in [
            signed_in
                .create_key(access::CreateKeyRequest {
                    expires: None,
                    described: long(),
                })
                .await
                .unwrap_err(),
            signed_in
                .update_key(access::UpdateKeyRequest {
                    key: key.id.clone(),
                    described: long(),
                })
                .await
                .unwrap_err(),
        ] {
            let over: virtax_machine::proto::OverLimit =
                virtax_program::failure_detail(&refused, "virtax.machine.OverLimit")
                    .expect("a name over the limit is OverLimit");
            assert_eq!(over.what(), virtax_machine::proto::over_limit::What::Name);
        }
        let mut with_key = access(&api, &made.secret);
        let me = with_key
            .me(access::MeRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(me.with, Some(me_answer::With::Key(key.id.clone())));
        networks(&api, &made.secret)
            .list(network::ListRequest::default())
            .await
            .unwrap();
        let refused = with_key
            .create_key(access::CreateKeyRequest::default())
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        let listed = signed_in
            .list_keys(access::ListKeysRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.keys.len(), 1);

        let pairing = open
            .pair(access::PairRequest {
                what: Some("vx on build-7".to_owned()),
            })
            .await
            .unwrap()
            .into_inner();
        let waiting = signed_in
            .pairing(access::PairingRequest {
                code: pairing.code.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(waiting.what.as_deref(), Some("vx on build-7"));
        let mut paired = open.clone();
        let waited = pairing.pairing.clone();
        let paired = tokio::spawn(async move {
            paired
                .paired(access::PairedRequest {
                    pairing: pairing.pairing,
                })
                .await
        });
        // A pairing is waited on by one call at a time: a second, while the
        // first waits, is refused at once as too many waiting.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let second = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            open.clone()
                .paired(access::PairedRequest { pairing: waited }),
        )
        .await
        .expect("a second wait on one pairing is answered at once")
        .unwrap_err();
        assert_eq!(second.code(), Code::ResourceExhausted, "{second:?}");
        signed_in
            .approve(access::ApproveRequest { code: pairing.code })
            .await
            .unwrap();
        let program = paired.await.unwrap().unwrap().into_inner();
        networks(&api, &program.token)
            .list(network::ListRequest::default())
            .await
            .unwrap();

        signed_in
            .revoke_key(access::RevokeKeyRequest { key: key.id })
            .await
            .unwrap();
        let revoked = networks(&api, &made.secret)
            .list(network::ListRequest::default())
            .await
            .unwrap_err();
        assert_eq!(revoked.code(), Code::PermissionDenied);

        signed_in.sign_out(access::SignOutRequest {}).await.unwrap();
        let out = signed_in.me(access::MeRequest {}).await.unwrap_err();
        assert_eq!(out.code(), Code::PermissionDenied);

        drop((open, signed_in, with_key, api));
        assert!(running.stop().await.success());
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test]
async fn only_the_people_the_configuration_admits_are_let_in() {
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
        .await
        .unwrap();
    let provider = Provider {
        issuer: format!("http://{}", listener.local_addr().unwrap()),
        nonces: Arc::default(),
        people: Arc::default(),
        subjects: Arc::default(),
    };
    let routes = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/token", post(token))
        .with_state(provider.clone());
    tokio::spawn(async move { axum::serve(listener, routes).await });
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"

            [common.sign_in]
            issuer = "{issuer}"
            client = "{CLIENT}"
            console = "{CONSOLE}"
            admit = {{ emails = ["Ada@Elsewhere.test"], domains = ["virtax.test"] }}

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            issuer = provider.issuer,
            keep = directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().unwrap()],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let mut open = AccessClient::new(api.clone());
    let people = [
        ("ada@elsewhere.test", serde_json::json!(true), true),
        ("grace@team.virtax.test", serde_json::json!("true"), true),
        ("BOB@VIRTAX.TEST", serde_json::json!(true), true),
        ("eve@elsewhere.test", serde_json::json!(true), false),
        ("mallory@virtax.test", serde_json::json!(false), false),
        ("trent@virtax.test", serde_json::Value::Null, false),
    ];
    for (n, (email, verified, admitted)) in people.into_iter().enumerate() {
        let begun = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                match open.begin(access::BeginRequest {}).await {
                    Ok(begun) => return begun.into_inner(),
                    Err(status) if status.code() == Code::Unavailable => {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Err(status) => panic!("begin failed: {status}"),
                }
            }
        })
        .await
        .unwrap();
        let at = url::Url::parse(&begun.at).unwrap();
        let asked: HashMap<String, String> = at.query_pairs().into_owned().collect();
        let code = format!("code-{n}");
        provider
            .nonces
            .lock()
            .unwrap()
            .insert(code.clone(), asked["nonce"].clone());
        provider
            .people
            .lock()
            .unwrap()
            .insert(code.clone(), (email.to_owned(), verified));
        let finished = open
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code={code}&state={}", begun.attempt),
            })
            .await;
        match (admitted, finished) {
            (true, Ok(session)) => {
                assert_eq!(session.into_inner().person.unwrap().email, email);
            }
            (false, Err(status)) => {
                assert_eq!(status.code(), Code::PermissionDenied, "{email}");
                let detail: access::NotAdmitted =
                    virtax_program::failure_detail(&status, "virtax.control.access.NotAdmitted")
                        .unwrap();
                assert_eq!(detail.email, email);
            }
            (admitted, other) => panic!("{email}: admitted {admitted}, got {other:?}"),
        }
    }
    running.stop().await;
}

#[tokio::test]
async fn a_sign_in_and_a_pairing_outlast_a_restart_of_the_control_node() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let listener =
            tokio::net::TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
                .await
                .unwrap();
        let provider = Provider {
            issuer: format!("http://{}", listener.local_addr().unwrap()),
            nonces: Arc::default(),
            people: Arc::default(),
            subjects: Arc::default(),
        };
        let routes = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/token", post(token))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });
        let config = directory.path().join("control.toml");
        std::fs::write(
            &config,
            format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "{address}" }}]
                kek = "kek"
                node_key = "node-key"

                [common.sign_in]
                issuer = "{issuer}"
                client = "{CLIENT}"
                console = "{CONSOLE}"

                [own]
                name = "ctl-0"
                at = "{address}"
                listen = "{address}"
                keep = "{keep}"
                "#,
                issuer = provider.issuer,
                keep = directory.path().join("keep").display()
            ),
        )
        .unwrap();
        let program = env!("CARGO_BIN_EXE_virtax-control");
        let start = || Running::start(program, &["--config", config.to_str().unwrap()]);
        let led = |api: Channel| async move {
            let mut open = AccessClient::new(api);
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                loop {
                    match open.begin(access::BeginRequest {}).await {
                        Ok(begun) => return begun.into_inner(),
                        Err(status) if status.code() == Code::Unavailable => {
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        }
                        Err(status) => panic!("begin failed: {status}"),
                    }
                }
            })
            .await
            .unwrap()
        };

        let mut running = start();
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let begun = led(api.clone()).await;
        let at = url::Url::parse(&begun.at).unwrap();
        let asked: HashMap<String, String> = at.query_pairs().into_owned().collect();
        provider
            .nonces
            .lock()
            .unwrap()
            .insert("code-1".to_owned(), asked["nonce"].clone());
        drop(api);
        assert!(running.stop().await.success());

        let mut running = start();
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        led(api.clone()).await;
        let mut open = AccessClient::new(api.clone());
        let session = open
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code=code-1&state={}", begun.attempt),
            })
            .await
            .expect("a sign-in begun before the restart finishes after it")
            .into_inner();
        let pairing = open
            .pair(access::PairRequest {
                what: Some("vx on build-7".to_owned()),
            })
            .await
            .unwrap()
            .into_inner();
        drop((api, open));
        assert!(running.stop().await.success());

        let mut running = start();
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        led(api.clone()).await;
        let mut signed_in = access(&api, &session.token);
        let waiting = signed_in
            .pairing(access::PairingRequest {
                code: pairing.code.clone(),
            })
            .await
            .expect("a pairing made before the restart is known after it")
            .into_inner();
        assert_eq!(waiting.what.as_deref(), Some("vx on build-7"));
        let mut paired = AccessClient::new(api.clone());
        let paired = tokio::spawn(async move {
            paired
                .paired(access::PairedRequest {
                    pairing: pairing.pairing,
                })
                .await
        });
        signed_in
            .approve(access::ApproveRequest { code: pairing.code })
            .await
            .unwrap();
        let program = paired.await.unwrap().unwrap().into_inner();
        networks(&api, &program.token)
            .list(network::ListRequest::default())
            .await
            .unwrap();
        let again = AccessClient::new(api.clone())
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code=code-1&state={}", begun.attempt),
            })
            .await
            .unwrap_err();
        assert_eq!(again.code(), Code::NotFound);
        drop((api, signed_in));
        assert!(running.stop().await.success());
    })
    .await
    .expect("the test ends in time, and its control node stops with it");
}

/// Who a person is, as control says it, comes from the newest session they
/// started, whatever order the sessions' hashes sort in: the same person
/// signs in with one email, then another, until the session whose hash sorts
/// last carries another email than the newest one.
#[tokio::test]
async fn a_person_is_who_their_newest_session_says_whatever_the_hashes() {
    use sha2::{Digest, Sha256};
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
        .await
        .unwrap();
    let provider = Provider {
        issuer: format!("http://{}", listener.local_addr().unwrap()),
        nonces: Arc::default(),
        people: Arc::default(),
        subjects: Arc::default(),
    };
    let routes = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/token", post(token))
        .with_state(provider.clone());
    tokio::spawn(async move { axum::serve(listener, routes).await });
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"

            [common.sign_in]
            issuer = "{issuer}"
            client = "{CLIENT}"
            console = "{CONSOLE}"

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            issuer = provider.issuer,
            keep = directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().unwrap()],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let mut open = AccessClient::new(api.clone());
    let emails = ["ada@virtax.test", "ada@elsewhere.test"];
    let mut sessions: Vec<(Vec<u8>, String, String)> = Vec::new();
    for n in 0..40 {
        let begun = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                match open.begin(access::BeginRequest {}).await {
                    Ok(begun) => return begun.into_inner(),
                    Err(status) if status.code() == Code::Unavailable => {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Err(status) => panic!("begin failed: {status}"),
                }
            }
        })
        .await
        .unwrap();
        let at = url::Url::parse(&begun.at).unwrap();
        let asked: HashMap<String, String> = at.query_pairs().into_owned().collect();
        let code = format!("code-{n}");
        let email = emails[n % 2];
        provider
            .nonces
            .lock()
            .unwrap()
            .insert(code.clone(), asked["nonce"].clone());
        provider
            .people
            .lock()
            .unwrap()
            .insert(code.clone(), (email.to_owned(), serde_json::json!(true)));
        let session = open
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code={code}&state={}", begun.attempt),
            })
            .await
            .unwrap()
            .into_inner();
        sessions.push((
            Sha256::digest(session.token.as_bytes()).to_vec(),
            email.to_owned(),
            session.token,
        ));
        let last_by_hash = sessions.iter().max().map(|(_, email, _)| email.clone());
        if n > 0 && last_by_hash.as_deref() != Some(email) {
            break;
        }
    }
    let (_, newest, token) = sessions.last().cloned().unwrap();
    let (_, by_hash, _) = sessions.iter().max().cloned().unwrap();
    assert_ne!(
        newest, by_hash,
        "the session whose hash sorts last carries another email than the newest"
    );
    let me = access(&api, &token)
        .me(access::MeRequest {})
        .await
        .unwrap()
        .into_inner();
    let person = me.person.unwrap();
    assert_eq!(person.id, "person-1");
    assert_eq!(
        person.email,
        newest,
        "after {} sign-ins, the newest session's email",
        sessions.len()
    );
    running.stop().await;
}

#[tokio::test]
async fn each_person_lists_only_its_own_keys_in_the_order_made() {
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
        .await
        .unwrap();
    let provider = Provider {
        issuer: format!("http://{}", listener.local_addr().unwrap()),
        ..Provider::default()
    };
    let routes = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/token", post(token))
        .with_state(provider.clone());
    tokio::spawn(async move { axum::serve(listener, routes).await });
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"

            [common.sign_in]
            issuer = "{issuer}"
            client = "{CLIENT}"
            console = "{CONSOLE}"

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            issuer = provider.issuer,
            keep = directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().unwrap()],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let mut open = AccessClient::new(api.clone());
    let mut people = Vec::new();
    for (code, email, subject) in [
        ("code-ada", "ada@virtax.test", "person-ada"),
        ("code-grace", "grace@virtax.test", "person-grace"),
    ] {
        let begun = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                match open.begin(access::BeginRequest {}).await {
                    Ok(begun) => return begun.into_inner(),
                    Err(status) if status.code() == Code::Unavailable => {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Err(status) => panic!("begin failed: {status}"),
                }
            }
        })
        .await
        .unwrap();
        let at = url::Url::parse(&begun.at).unwrap();
        let asked: HashMap<String, String> = at.query_pairs().into_owned().collect();
        provider
            .nonces
            .lock()
            .unwrap()
            .insert(code.to_owned(), asked["nonce"].clone());
        provider
            .people
            .lock()
            .unwrap()
            .insert(code.to_owned(), (email.to_owned(), serde_json::json!(true)));
        provider
            .subjects
            .lock()
            .unwrap()
            .insert(code.to_owned(), subject.to_owned());
        let session = open
            .finish(access::FinishRequest {
                attempt: begun.attempt.clone(),
                answer: format!("{CONSOLE}/?code={code}&state={}", begun.attempt),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(session.person.unwrap().id, subject);
        people.push((access(&api, &session.token), Vec::new()));
    }
    for _ in 0..3 {
        for (signed_in, made) in &mut people {
            let key = signed_in
                .create_key(access::CreateKeyRequest::default())
                .await
                .unwrap()
                .into_inner()
                .key
                .unwrap();
            made.push(key.id);
        }
    }
    for (signed_in, made) in &mut people {
        let listed: Vec<String> = signed_in
            .list_keys(access::ListKeysRequest::default())
            .await
            .unwrap()
            .into_inner()
            .keys
            .into_iter()
            .map(|key| key.id)
            .collect();
        assert_eq!(listed, *made);
    }
    drop((open, people, api));
    assert!(running.stop().await.success());
}

/// A channel to `at` whose connections come from `from`, as a second caller
/// on another address would.
async fn from(at: SocketAddr, from: Ipv4Addr) -> Channel {
    tonic::transport::Endpoint::from_shared(format!("http://{at}"))
        .expect("a valid address")
        .connect_with_connector(tower::service_fn(move |_: http::Uri| async move {
            let socket = tokio::net::TcpSocket::new_v4()?;
            socket.bind(SocketAddr::new(from.into(), 0))?;
            socket.connect(at).await.map(hyper_util::rt::TokioIo::new)
        }))
        .await
        .expect("the control node answers")
}

fn refused_as_too_many(status: &tonic::Status) -> bool {
    status.code() == Code::ResourceExhausted
        && status.message() == "too many sign-ins or pairings are waiting; ask again later"
}

#[tokio::test]
async fn one_address_has_at_most_32_sign_ins_and_32_pairings_in_progress_at_once() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let provider_at = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
        let listener = tokio::net::TcpListener::bind(provider_at).await.unwrap();
        let provider = Provider {
            issuer: format!("http://{}", listener.local_addr().unwrap()),
            ..Provider::default()
        };
        let routes = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/token", post(token))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });

        let config = directory.path().join("control.toml");
        std::fs::write(
            &config,
            format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "{address}" }}]
                kek = "kek"
                node_key = "node-key"

                [common.sign_in]
                issuer = "{issuer}"
                client = "{CLIENT}"
                console = "{CONSOLE}"

                [own]
                name = "ctl-0"
                at = "{address}"
                listen = "{address}"
                keep = "{keep}"
                "#,
                issuer = provider.issuer,
                keep = directory.path().join("keep").display()
            ),
        )
        .unwrap();
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let at = SocketAddr::new(address.into(), PORT);
        let _ready = tcp(&mut running, at).await;
        let [_, b, c, d] = address.octets();
        let one = from(at, Ipv4Addr::new(127, b, c, d.wrapping_add(1).max(1))).await;
        let other = from(at, Ipv4Addr::new(127, b, c, d.wrapping_add(2).max(1))).await;

        // The cluster's first change raises it to the rules this build applies: a sign-in
        // begun before is counted by the 1,000 alone.
        loop {
            match AccessClient::new(other.clone())
                .begin(access::BeginRequest {})
                .await
            {
                Ok(_) => break,
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(status) => panic!("the first begin failed: {status}"),
            }
        }
        let mut open = AccessClient::new(one.clone());
        let mut begun = Vec::new();
        while begun.len() < 32 {
            match open.begin(access::BeginRequest {}).await {
                Ok(answer) => begun.push(answer.into_inner().attempt),
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(status) => panic!("begin {} failed: {status}", begun.len() + 1),
            }
        }
        let refused = open.begin(access::BeginRequest {}).await.unwrap_err();
        assert!(
            refused_as_too_many(&refused),
            "the 33rd of one address: {refused:?}"
        );
        AccessClient::new(other.clone())
            .begin(access::BeginRequest {})
            .await
            .expect("another address begins its own");

        for n in 0..32 {
            open.pair(access::PairRequest::default())
                .await
                .unwrap_or_else(|status| panic!("pairing {} failed: {status}", n + 1));
        }
        let refused = open.pair(access::PairRequest::default()).await.unwrap_err();
        assert!(
            refused_as_too_many(&refused),
            "the 33rd pairing of one address: {refused:?}"
        );
        AccessClient::new(other)
            .pair(access::PairRequest::default())
            .await
            .expect("another address pairs its own");
    })
    .await
    .expect("the test ends within two minutes");
}

fn node_key(key: &str) -> virtax_cluster::configuration::NodeKey {
    toml::Value::String(key.to_owned())
        .try_into()
        .expect("a node key")
}

/// A PROXY v2 header naming `caller`, with `said` in the field that says what a node
/// of the cluster vouches for.
fn proxy_header(caller: Ipv4Addr, said: Option<&[u8]>) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&caller.octets());
    body.extend_from_slice(&[127, 0, 0, 1]);
    body.extend_from_slice(&50000u16.to_be_bytes());
    body.extend_from_slice(&7400u16.to_be_bytes());
    if let Some(said) = said {
        body.push(virtax_program::carried::VOUCHED);
        body.extend_from_slice(
            &u16::try_from(said.len())
                .expect("a short vouch")
                .to_be_bytes(),
        );
        body.extend_from_slice(said);
    }
    let mut header = virtax_program::carried::SIGNATURE.to_vec();
    header.extend_from_slice(&[0x21, 0x11]);
    header.extend_from_slice(
        &u16::try_from(body.len())
            .expect("a short header")
            .to_be_bytes(),
    );
    header.extend_from_slice(&body);
    header
}

/// A channel to `at` from `from` whose connections each open with `header`, as an
/// ingress node's copy of a caller's connection does.
/// A header made for a connection's two ends.
type Header = Box<dyn Fn(SocketAddr, SocketAddr) -> Vec<u8> + Send + Sync>;

async fn carrying(
    at: SocketAddr,
    from: Ipv4Addr,
    header: impl Fn(SocketAddr, SocketAddr) -> Vec<u8> + Clone + Send + 'static,
) -> Result<Channel, tonic::transport::Error> {
    tonic::transport::Endpoint::from_shared(format!("http://{at}"))
        .expect("a valid address")
        .connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let header = header.clone();
            async move {
                use tokio::io::AsyncWriteExt as _;
                let socket = tokio::net::TcpSocket::new_v4()?;
                socket.bind(SocketAddr::new(from.into(), 0))?;
                let mut stream = socket.connect(at).await?;
                let header = header(stream.local_addr()?, stream.peer_addr()?);
                stream.write_all(&header).await?;
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
            }
        }))
        .await
}

#[tokio::test]
async fn a_caller_is_counted_by_the_address_a_node_of_the_cluster_vouches_for() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let provider_at = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
        let listener = tokio::net::TcpListener::bind(provider_at).await.unwrap();
        let provider = Provider {
            issuer: format!("http://{}", listener.local_addr().unwrap()),
            ..Provider::default()
        };
        let routes = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/token", post(token))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });
        let config = directory.path().join("control.toml");
        std::fs::write(
            &config,
            format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "{address}" }}]
                kek = "kek"
                node_key = "node-key"

                [common.sign_in]
                issuer = "{issuer}"
                client = "{CLIENT}"
                console = "{CONSOLE}"

                [own]
                name = "ctl-0"
                at = "{address}"
                listen = "{address}"
                keep = "{keep}"
                "#,
                issuer = provider.issuer,
                keep = directory.path().join("keep").display()
            ),
        )
        .unwrap();
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let at = SocketAddr::new(address.into(), PORT);
        let _ready = tcp(&mut running, at).await;
        let [_, b, c, d] = address.octets();
        let ingress = Ipv4Addr::new(127, b, c, d.wrapping_add(1).max(1));
        let vouch = virtax_cluster::proof::Vouch::new(&node_key("node-key"));
        let caller = Ipv4Addr::new(203, 0, 113, 9);
        // What a node says of `named` carried on the connection from `from` to `to`.
        let said_of = |named: Ipv4Addr, from: SocketAddr, to: SocketAddr| {
            virtax_cluster::proof::Vouched::Carried {
                caller: SocketAddr::new(named.into(), 50000),
                called: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 7400),
                from,
                to,
            }
        };
        let vouched = {
            let vouch = vouch.clone();
            move |from, to| {
                proxy_header(
                    caller,
                    Some(&vouch.of(&said_of(caller, from, to), SystemTime::now())),
                )
            }
        };

        loop {
            match AccessClient::new(from(at, ingress).await)
                .begin(access::BeginRequest {})
                .await
            {
                Ok(_) => break,
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(status) => panic!("the first begin failed: {status}"),
            }
        }

        // The ingress node is one of the cluster's; a worker holds the node key too.
        let worker = Ipv4Addr::new(127, b, c, d.wrapping_add(2).max(2));
        let operator = common::operator(&config).await;
        for (name, kind) in [
            (
                "ingress-0",
                virtax_cluster::proto::learner::Kind::Ingress(virtax_cluster::proto::Ingress {
                    name: "ingress-0".to_owned(),
                    at: ingress.to_string(),
                }),
            ),
            (
                "worker-0",
                virtax_cluster::proto::learner::Kind::Worker(virtax_cluster::proto::Worker {
                    name: "worker-0".to_owned(),
                    at: worker.to_string(),
                }),
            ),
        ] {
            ClusterClient::with_interceptor(from(at, ingress).await, operator.clone())
                .join(cluster::JoinRequest {
                    node: Some(virtax_cluster::proto::Learner { kind: Some(kind) }),
                    applies: Some(virtax_cluster::APPLIES),
                })
                .await
                .unwrap_or_else(|status| panic!("{name} joins: {status}"));
        }

        // A worker's own header, vouched for with the key it holds, is not believed: it
        // is dropped, the connection goes on, and its calls are counted as its own.
        let mut theirs = AccessClient::new(
            carrying(at, worker, vouched.clone())
                .await
                .expect("a worker's connection is taken, its header dropped"),
        );
        for n in 0..32 {
            theirs
                .begin(access::BeginRequest {})
                .await
                .unwrap_or_else(|status| panic!("the worker's begin {} failed: {status}", n + 1));
        }
        for refused in [
            theirs.begin(access::BeginRequest {}).await.unwrap_err(),
            AccessClient::new(from(at, worker).await)
                .begin(access::BeginRequest {})
                .await
                .unwrap_err(),
        ] {
            assert!(
                refused_as_too_many(&refused),
                "the worker's 33rd, counted as its own and not as the caller it named: {refused:?}"
            );
        }

        // Through an ingress node: the caller it names, vouched for, is counted, not the
        // connection's own address.
        let mut carried = AccessClient::new(
            carrying(at, ingress, vouched)
                .await
                .expect("a vouched header is taken"),
        );
        for n in 0..32 {
            carried
                .begin(access::BeginRequest {})
                .await
                .unwrap_or_else(|status| panic!("begin {} failed: {status}", n + 1));
        }
        let refused = carried.begin(access::BeginRequest {}).await.unwrap_err();
        assert!(
            refused_as_too_many(&refused),
            "the 33rd of the caller named: {refused:?}"
        );
        AccessClient::new(from(at, ingress).await)
            .begin(access::BeginRequest {})
            .await
            .expect("an ingress node's own call is counted by its address");

        // A header that no node vouched for, or vouched for another address, is not
        // believed: its connection is closed.
        let other = Ipv4Addr::new(203, 0, 113, 10);
        let elsewhere: SocketAddr = SocketAddr::new(ingress.into(), 1);
        let headers: Vec<Header> = vec![
            Box::new(move |_, _| proxy_header(other, None)),
            {
                let vouch = vouch.clone();
                Box::new(move |from, to| {
                    proxy_header(
                        other,
                        Some(&vouch.of(&said_of(caller, from, to), SystemTime::now())),
                    )
                })
            },
            Box::new(move |from, to| {
                let other_key = virtax_cluster::proof::Vouch::new(&node_key("other"));
                proxy_header(
                    caller,
                    Some(&other_key.of(&said_of(caller, from, to), SystemTime::now())),
                )
            }),
            {
                // Heard on another connection, and sent again on this one.
                let vouch = vouch.clone();
                Box::new(move |_, to| {
                    proxy_header(
                        caller,
                        Some(&vouch.of(&said_of(caller, elsewhere, to), SystemTime::now())),
                    )
                })
            },
        ];
        for header in headers {
            let header = std::sync::Arc::new(header);
            let call = match carrying(at, ingress, move |from, to| header(from, to)).await {
                Ok(channel) => AccessClient::new(channel)
                    .begin(access::BeginRequest {})
                    .await
                    .err(),
                Err(error) => panic!("a connection with an unbelieved header is taken: {error}"),
            };
            assert!(
                call.is_none(),
                "an unbelieved header is dropped and the call served: {call:?}"
            );
        }
        // What the ingress node carried unbelieved is counted under its own address.
        let mut more = 0;
        let refused = loop {
            match AccessClient::new(from(at, ingress).await)
                .begin(access::BeginRequest {})
                .await
            {
                Ok(_) => more += 1,
                Err(status) => break status,
            }
            assert!(more <= 32, "the ingress node's address is never full");
        };
        assert!(refused_as_too_many(&refused), "{refused:?}");
        assert!(
            more < 32,
            "the unbelieved calls were counted under it: {more} more"
        );

        // Through the console: the browser it vouches for is counted.
        use base64::Engine as _;
        let browser = Ipv4Addr::new(198, 51, 100, 7);
        let vouched = base64::engine::general_purpose::STANDARD_NO_PAD.encode(vouch.of(
            &virtax_cluster::proof::Vouched::Browser(browser.into()),
            SystemTime::now(),
        ));
        // The console calls from loopback, beside this node, and names the node that
        // carried the browser's request to it.
        let console = from(at, Ipv4Addr::new(127, b, c, d.wrapping_add(3).max(3))).await;
        let begin_via = |vouched: &str, via: Ipv4Addr| {
            let mut request = tonic::Request::new(access::BeginRequest {});
            request
                .metadata_mut()
                .insert("virtax-browser", browser.to_string().parse().unwrap());
            request
                .metadata_mut()
                .insert("virtax-browser-vouch", vouched.parse().unwrap());
            request
                .metadata_mut()
                .insert("virtax-browser-via", via.to_string().parse().unwrap());
            request
        };
        let begin = |vouched: &str| begin_via(vouched, ingress);
        for n in 0..32 {
            AccessClient::new(console.clone())
                .begin(begin(&vouched))
                .await
                .unwrap_or_else(|status| panic!("the browser's begin {} failed: {status}", n + 1));
        }
        let refused = AccessClient::new(console.clone())
            .begin(begin(&vouched))
            .await
            .unwrap_err();
        assert!(
            refused_as_too_many(&refused),
            "the browser's 33rd: {refused:?}"
        );
        // A browser not believed is counted under the ingress node that carried it to the
        // console, which is full already; one no ingress node carried, under the call's own
        // peer, whatever it names: the worker's count is not spent by naming it.
        let forged = base64::engine::general_purpose::STANDARD_NO_PAD.encode([0; 40]);
        let refused = AccessClient::new(console.clone())
            .begin(begin(&forged))
            .await
            .unwrap_err();
        assert!(
            refused_as_too_many(&refused),
            "a browser whose vouch fails, counted under its ingress node: {refused:?}"
        );
        AccessClient::new(console.clone())
            .begin(begin_via(&vouched, worker))
            .await
            .expect("a browser a worker carried, counted under the console's own peer");
    })
    .await
    .expect("the test ends within two minutes");
}

/// A configuration of one of two control nodes, both asking `issuer` for
/// sign-ins.
fn one_of_two(
    directory: &std::path::Path,
    own: (&str, Ipv4Addr),
    other: (&str, Ipv4Addr),
    issuer: &str,
) -> std::path::PathBuf {
    let config = directory.join(format!("{}.toml", own.0));
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "{own_name}", at = "{own_at}" }}, {{ name = "{other_name}", at = "{other_at}" }}]
            kek = "kek"
            node_key = "node-key"

            [common.sign_in]
            issuer = "{issuer}"
            client = "{CLIENT}"
            console = "{CONSOLE}"

            [own]
            name = "{own_name}"
            at = "{own_at}"
            listen = "{own_at}"
            keep = "{keep}"
            "#,
            own_name = own.0,
            own_at = own.1,
            other_name = other.0,
            other_at = other.1,
            keep = directory.join(own.0).display()
        ),
    )
    .expect("the configuration is written");
    config
}

/// A sign-in or a pairing whose caller goes while the cluster has not yet
/// answered its proposal still counts against the caller's address: the
/// cluster may take it all the same. Here the leader's follower is
/// stopped, so that every proposal waits, and each caller goes while it
/// does; once the follower is back, the address has no more room, and
/// another address has its own.
#[tokio::test]
async fn a_sign_in_or_a_pairing_whose_caller_goes_while_it_is_proposed_still_counts() {
    tokio::time::timeout(std::time::Duration::from_secs(150), async {
        let directory = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let provider = Provider {
            issuer: format!("http://{}", listener.local_addr().unwrap()),
            ..Provider::default()
        };
        let routes = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/token", post(token))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });

        let addresses = [loopback(), loopback()];
        assert_ne!(addresses[0], addresses[1]);
        let names = ["ctl-0", "ctl-1"];
        let configs = [
            one_of_two(
                directory.path(),
                (names[0], addresses[0]),
                (names[1], addresses[1]),
                &provider.issuer,
            ),
            one_of_two(
                directory.path(),
                (names[1], addresses[1]),
                (names[0], addresses[0]),
                &provider.issuer,
            ),
        ];
        let start = |config: &std::path::Path| {
            Running::start(
                env!("CARGO_BIN_EXE_virtax-control"),
                &["--config", config.to_str().expect("the path is UTF-8")],
            )
        };
        let mut running = [Some(start(&configs[0])), Some(start(&configs[1]))];
        let mut apis = Vec::new();
        for (n, address) in addresses.iter().enumerate() {
            let node = running[n].as_mut().expect("it runs");
            apis.push(tcp(node, SocketAddr::new((*address).into(), PORT)).await);
        }
        let proof = common::operator(&configs[0]).await;
        let leader = loop {
            if let Ok(nodes) = ClusterClient::with_interceptor(apis[0].clone(), proof.clone())
                .nodes(cluster::NodesRequest {})
                .await
                && let Some(leader) = nodes.into_inner().leader
            {
                break names
                    .iter()
                    .position(|name| *name == leader)
                    .expect("one of the two");
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        let follower = 1 - leader;
        let at = SocketAddr::new(addresses[leader].into(), PORT);
        let caller = |last: u8| {
            let address = Ipv4Addr::new(127, 254, 31, last);
            assert!(!addresses.contains(&address));
            from(at, address)
        };
        let one = caller(10).await;
        let other = caller(11).await;

        // The cluster takes changes: its first raises it to this build's rules.
        loop {
            match AccessClient::new(other.clone())
                .begin(access::BeginRequest {})
                .await
            {
                Ok(_) => break,
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(status) => panic!("the first begin failed: {status}"),
            }
        }

        // No proposal is agreed while the follower is away: the callers ask at
        // once, as many as may wait their turn together, and go while their
        // proposals wait. One the leader answers first, once it is no longer
        // sure that it leads, was proposed all the same.
        drop(running[follower].take());
        let mut calls = Vec::new();
        for _ in 0..32 {
            let mut asking = AccessClient::new(one.clone());
            calls.push(tokio::spawn(async move {
                asking.begin(access::BeginRequest {}).await.map(|_| ())
            }));
            let mut asking = AccessClient::new(one.clone());
            calls.push(tokio::spawn(async move {
                asking
                    .pair(access::PairRequest::default())
                    .await
                    .map(|_| ())
            }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let mut gone = 0;
        for call in calls {
            if call.is_finished() {
                let answered = call.await.expect("the call ran");
                assert!(
                    answered
                        .as_ref()
                        .is_err_and(|status| status.code() == Code::Unavailable),
                    "answered without its follower: {answered:?}"
                );
            } else {
                call.abort();
                gone += 1;
            }
        }
        assert!(gone > 0, "no caller went while its proposal waited");

        running[follower] = Some(start(&configs[follower]));
        let mut open = AccessClient::new(one.clone());
        let refused = loop {
            match open.begin(access::BeginRequest {}).await {
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                answered => break answered,
            }
        };
        assert!(
            refused.as_ref().is_err_and(refused_as_too_many),
            "the 33rd sign-in of an address whose 32 went while proposed: {refused:?} (or, on a machine too loaded, some went before their proposal was made, within the 300 ms)"
        );
        let refused = open.pair(access::PairRequest::default()).await;
        assert!(
            refused.as_ref().is_err_and(refused_as_too_many),
            "the 33rd pairing of an address whose 32 went while proposed: {refused:?}"
        );
        AccessClient::new(other.clone())
            .begin(access::BeginRequest {})
            .await
            .expect("another address begins its own");
        AccessClient::new(other)
            .pair(access::PairRequest::default())
            .await
            .expect("another address pairs its own");
    })
    .await
    .expect("the test ends within two and a half minutes");
}

/// A sign-in or a pairing the cluster was never asked to take frees its
/// caller's place at once: nothing of it is held. Here no control node leads
/// (the leader's follower is stopped), so each is answered NoLeader, never
/// proposed; 33 of them from one address leave it room for more.
#[tokio::test]
async fn a_sign_in_or_a_pairing_never_proposed_frees_its_place_at_once() {
    tokio::time::timeout(std::time::Duration::from_secs(150), async {
        let directory = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let provider = Provider {
            issuer: format!("http://{}", listener.local_addr().unwrap()),
            ..Provider::default()
        };
        let routes = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/token", post(token))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });

        let addresses = [loopback(), loopback()];
        assert_ne!(addresses[0], addresses[1]);
        let names = ["ctl-0", "ctl-1"];
        let configs = [
            one_of_two(
                directory.path(),
                (names[0], addresses[0]),
                (names[1], addresses[1]),
                &provider.issuer,
            ),
            one_of_two(
                directory.path(),
                (names[1], addresses[1]),
                (names[0], addresses[0]),
                &provider.issuer,
            ),
        ];
        let start = |config: &std::path::Path| {
            Running::start(
                env!("CARGO_BIN_EXE_virtax-control"),
                &["--config", config.to_str().expect("the path is UTF-8")],
            )
        };
        let mut running = [Some(start(&configs[0])), Some(start(&configs[1]))];
        let mut apis = Vec::new();
        for (n, address) in addresses.iter().enumerate() {
            let node = running[n].as_mut().expect("it runs");
            apis.push(tcp(node, SocketAddr::new((*address).into(), PORT)).await);
        }
        let proof = common::operator(&configs[0]).await;
        let leader = loop {
            if let Ok(nodes) = ClusterClient::with_interceptor(apis[0].clone(), proof.clone())
                .nodes(cluster::NodesRequest {})
                .await
                && let Some(leader) = nodes.into_inner().leader
            {
                break names
                    .iter()
                    .position(|name| *name == leader)
                    .expect("one of the two");
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        let at = SocketAddr::new(addresses[leader].into(), PORT);
        let caller = |last: u8| {
            let address = Ipv4Addr::new(127, 254, 32, last);
            assert!(!addresses.contains(&address));
            from(at, address)
        };
        let one = caller(10).await;
        let probe = caller(12).await;
        loop {
            match AccessClient::new(probe.clone())
                .begin(access::BeginRequest {})
                .await
            {
                Ok(_) => break,
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(status) => panic!("the first begin failed: {status}"),
            }
        }

        // Once the leader is no longer sure that it leads, a change is not
        // put to the control nodes at all. The probe's own calls in between
        // may be answered unknown, and those count: they are its, not one's.
        drop(running[1 - leader].take());
        let no_leader = |status: &tonic::Status| {
            status.code() == Code::Unavailable
                && status.message() == "no control node is leading right now"
        };
        loop {
            match AccessClient::new(probe.clone())
                .begin(access::BeginRequest {})
                .await
            {
                Err(status) if no_leader(&status) => break,
                _ => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
            }
        }
        let mut asking = AccessClient::new(one.clone());
        for n in 0..33 {
            let begun = asking.begin(access::BeginRequest {}).await;
            assert!(
                begun.as_ref().is_err_and(no_leader),
                "sign-in {n} with no leader: {begun:?}"
            );
            let paired = asking.pair(access::PairRequest::default()).await;
            assert!(
                paired.as_ref().is_err_and(no_leader),
                "pairing {n} with no leader: {paired:?}"
            );
        }
    })
    .await
    .expect("the test ends within two and a half minutes");
}
