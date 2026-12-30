use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, Request, Response, Status, async_trait};
use virtax_control_api::access as a;
use virtax_program::testing::{Running, loopback};

static BEGUN: Mutex<usize> = Mutex::new(0);
static FINISHED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);
static ASKED: Mutex<usize> = Mutex::new(0);

/// Control, as far as sign-in goes: every begin gives an attempt; a finish
/// with the right answer gives a session, once an attempt; a wrong one is
/// refused.
#[derive(Clone)]
struct Control;

#[async_trait]
impl a::access_server::Access for Control {
    async fn begin(&self, _: Request<a::BeginRequest>) -> Result<Response<a::BeginAnswer>, Status> {
        let mut begun = BEGUN.lock().expect("begun");
        *begun += 1;
        Ok(Response::new(a::BeginAnswer {
            attempt: format!("attempt-{begun}"),
            at: "https://provider.virtax.test/authorize".to_owned(),
        }))
    }

    async fn finish(
        &self,
        request: Request<a::FinishRequest>,
    ) -> Result<Response<a::Session>, Status> {
        *ASKED.lock().expect("asked") += 1;
        let finish = request.into_inner();
        if !finish.answer.contains("code=right") {
            return Err(Status::invalid_argument(
                "the provider's answer does not vouch for anyone",
            ));
        }
        if !FINISHED.lock().expect("finished").insert(finish.attempt) {
            return Err(Status::new(
                Code::NotFound,
                "no such sign-in is under way; it may have taken too long",
            ));
        }
        let until = SystemTime::now() + Duration::from_secs(3600);
        Ok(Response::new(a::Session {
            token: "tok-1".to_owned(),
            person: None,
            until: Some(prost_types::Timestamp::from(until)),
        }))
    }
}

async fn control(at: std::net::Ipv4Addr) {
    let listener = TcpListener::bind(SocketAddr::new(at.into(), virtax_client::api::PORT))
        .await
        .expect("the control API's port on the test's own address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(a::access_server::AccessServer::new(Control))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
}

fn console(host: std::net::Ipv4Addr, port: u16, config: &std::path::Path) -> (Running, SocketAddr) {
    let at = SocketAddr::new(host.into(), port);
    let running = Running::start_alone(
        env!("CARGO_BIN_EXE_virtax-console"),
        &[
            "--listen",
            &at.to_string(),
            "--control",
            &host.to_string(),
            "--config",
            &config.to_string_lossy(),
        ],
    );
    (running, at)
}

/// What the console answers `request`: its status line, the attempt cookie
/// it sets if any, and its body.
async fn asked(
    running: &mut Running,
    at: SocketAddr,
    request: String,
) -> (String, Option<String>, Value) {
    let started = Instant::now();
    let mut stream = loop {
        match TcpStream::connect(at).await {
            Ok(stream) => break stream,
            Err(_) => {
                assert_eq!(
                    running.exited(),
                    None,
                    "the console exited before it listened"
                );
                assert!(
                    started.elapsed() < Duration::from_secs(20),
                    "the console never listened"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    stream
        .write_all(request.as_bytes())
        .await
        .expect("the console takes the request");
    let mut answer = Vec::new();
    stream
        .read_to_end(&mut answer)
        .await
        .expect("the console answers");
    let answer = String::from_utf8_lossy(&answer).into_owned();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap_or((&answer, ""));
    let status = head.lines().next().unwrap_or_default().to_owned();
    let cookie = head
        .lines()
        .filter_map(|line| line.strip_prefix("set-cookie: "))
        .filter_map(|cookie| cookie.split(';').next())
        .find(|pair| pair.starts_with("virtax-console-attempt="))
        .map(str::to_owned);
    (
        status,
        cookie,
        serde_json::from_str(body).unwrap_or(Value::Null),
    )
}

fn post(path: &str, cookie: Option<&str>, body: &str) -> String {
    let cookie = cookie
        .map(|cookie| format!("Cookie: {cookie}\r\n"))
        .unwrap_or_default();
    format!(
        "POST {path} HTTP/1.1\r\nHost: console\r\nContent-Type: application/json\r\n{cookie}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// A sign-in begun at one console of the cluster is finished at any: the
/// console keeps nothing of it but what it gives the browser, and control
/// alone lets it be finished, once. What no console of this cluster sealed,
/// an earlier build's among it, is no sign-in, and control is not asked.
#[tokio::test]
async fn a_sign_in_begun_at_one_console_is_finished_at_any_and_once() {
    let host = loopback();
    control(host).await;
    let config = std::env::temp_dir().join(format!(
        "virtax-console-attempts-{}.toml",
        std::process::id()
    ));
    std::fs::write(
        &config,
        "[common]\ncontrols = []\nranges = []\nkek = \"kek\"\nnode_key = \"node\"\n\n[own]\nname = \"ctl-0\"\nat = \"127.0.0.1\"\n",
    )
    .expect("the configuration is written");
    let (mut one, at_one) = console(host, 7482, &config);
    let (mut other, at_other) = console(host, 7483, &config);
    let right = r#"{"answer":"https://console.virtax.test/?code=right"}"#;
    let wrong = r#"{"answer":"https://console.virtax.test/?code=wrong"}"#;

    let (status, cookie, body) = asked(&mut one, at_one, post("/console/signIn", None, "")).await;
    assert!(status.starts_with("HTTP/1.1 200"), "{status} {body}");
    let cookie = cookie.expect("an attempt cookie");
    assert!(
        !cookie.contains("attempt-"),
        "the attempt is not readable: {cookie}"
    );

    let (status, let_go, body) = asked(
        &mut other,
        at_other,
        post("/console/signedIn", Some(&cookie), right),
    )
    .await;
    assert!(status.starts_with("HTTP/1.1 200"), "{status} {body}");
    assert_eq!(
        let_go.as_deref(),
        Some("virtax-console-attempt="),
        "the attempt is let go"
    );

    let (status, let_go, body) = asked(
        &mut one,
        at_one,
        post("/console/signedIn", Some(&cookie), right),
    )
    .await;
    assert!(status.starts_with("HTTP/1.1 404"), "{status} {body}");
    assert_eq!(
        body["reason"], "no such sign-in is under way; it may have taken too long",
        "{body}"
    );
    assert_eq!(let_go.as_deref(), Some("virtax-console-attempt="));

    let (_, cookie, _) = asked(&mut other, at_other, post("/console/signIn", None, "")).await;
    let cookie = cookie.expect("an attempt cookie");
    let (status, let_go, body) = asked(
        &mut one,
        at_one,
        post("/console/signedIn", Some(&cookie), wrong),
    )
    .await;
    assert!(status.starts_with("HTTP/1.1 400"), "{status} {body}");
    assert_eq!(
        let_go.as_deref(),
        Some("virtax-console-attempt="),
        "let go whatever the answer"
    );

    let asked_before = *ASKED.lock().expect("asked");
    let an_earlier_builds = format!("virtax-console-attempt={}", "9f3c".repeat(16));
    let mut changed = cookie.clone().into_bytes();
    let last = changed.len() - 1;
    changed[last] = if changed[last] == b'A' { b'B' } else { b'A' };
    let changed = String::from_utf8(changed).expect("a cookie");
    for carried in [an_earlier_builds, changed] {
        let (status, _, body) = asked(
            &mut other,
            at_other,
            post("/console/signedIn", Some(&carried), right),
        )
        .await;
        assert!(
            status.starts_with("HTTP/1.1 404"),
            "{carried}: {status} {body}"
        );
        assert_eq!(body["failure"], "missing", "{body}");
    }
    assert_eq!(
        *ASKED.lock().expect("asked"),
        asked_before,
        "control is not asked"
    );

    assert!(one.stop().await.success());
    assert!(other.stop().await.success());
    std::fs::remove_file(&config).expect("the configuration is removed");
}
