use super::*;

fn sleeping(at: Ipv4Addr, phase: &str) -> String {
    format!(
        r#"
        [[machines]]
        id = "sleeping"
        address = "{at}"
        on = "worker-0"
        phase = "{phase}"
        "#
    )
}

fn waking_state(at: Ipv4Addr, made: &Made, mode: Mode, port: u16, phase: &str) -> String {
    [
        sleeping(at, phase),
        host(
            "w",
            "a.example.test",
            mode,
            "sleeping",
            port,
            "wakes = true",
        ),
        certificate_entry(made),
    ]
    .concat()
}

/// An http request for a host that wakes, while its machine is hibernated,
/// is held, and goes on to the machine the moment the cluster's state has
/// it running.
#[tokio::test]
async fn an_http_request_for_a_host_that_wakes_is_held_until_its_machine_runs() {
    let at = address(61);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let echo = echo_http(at, "woken").await;
    let ingress =
        Ingress::start(at, &waking_state(at, &made, Mode::Http, echo, "hibernated")).await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let asked = tokio::spawn(async move { get(&mut send, "a.example.test", "/held").await });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !asked.is_finished(),
        "the request is held while the machine wakes"
    );
    ingress.change(&waking_state(at, &made, Mode::Http, echo, "running"));
    let (status, body) = tokio::time::timeout(PATIENCE, asked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert!(body.starts_with("woken\n/held\n"), "{body}");
    ingress.stop().await;
}

/// A connection for a pass host that wakes is held, and its bytes go on to
/// the machine once it runs.
#[tokio::test]
async fn a_pass_connection_for_a_host_that_wakes_is_held_until_its_machine_runs() {
    let at = address(62);
    let made = certificate(&["a.example.test"]);
    let echo = echo_tls(at, &made).await;
    let ingress =
        Ingress::start(at, &waking_state(at, &made, Mode::Pass, echo, "hibernated")).await;
    let connecting = tokio::spawn(async move { tls(at, "a.example.test", &[]).await });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !connecting.is_finished(),
        "the connection is held while the machine wakes"
    );
    ingress.change(&waking_state(at, &made, Mode::Pass, echo, "running"));
    let stream = tokio::time::timeout(PATIENCE, connecting)
        .await
        .unwrap()
        .unwrap()
        .expect("the machine answers the held connection");
    assert_eq!(shown(&stream), made.der, "the machine's own certificate");
    ingress.stop().await;
}

/// A machine that the cluster's state never shows waking (wanted running)
/// after its wake was asked is answered as one that does not answer once
/// the wake counts as given up: 502 for an http host, after a few seconds.
#[tokio::test]
async fn a_machine_never_seen_waking_is_answered_502() {
    let at = address(63);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let ingress =
        Ingress::start(at, &waking_state(at, &made, Mode::Http, 8080, "hibernated")).await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let started = Instant::now();
    let (status, _) = get(&mut send, "a.example.test", "/").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_secs(5) && waited < Duration::from_secs(9),
        "{waited:?}"
    );
    ingress.stop().await;
}

/// A request for a host that wakes is held for as long as the cluster wakes
/// its machine, past ten seconds, and goes on once it runs.
#[tokio::test]
async fn a_request_is_held_for_as_long_as_the_machine_wakes() {
    let at = address(71);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let echo = echo_http(at, "woken").await;
    let ingress =
        Ingress::start(at, &waking_state(at, &made, Mode::Http, echo, "hibernated")).await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let asked = tokio::spawn(async move { get(&mut send, "a.example.test", "/long").await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    ingress.change(
        &waking_state(at, &made, Mode::Http, echo, "hibernated").replace(
            r#"phase = "hibernated""#,
            "phase = \"hibernated\"\n        wanted = \"running\"",
        ),
    );
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(!asked.is_finished(), "held while the machine wakes");
    ingress.change(&waking_state(at, &made, Mode::Http, echo, "running"));
    let (status, body) = tokio::time::timeout(PATIENCE, asked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert!(body.starts_with("woken\n/long\n"), "{body}");
    ingress.stop().await;
}

/// Only a hibernated machine is woken: a stopped one, and a hibernated one
/// behind a host that does not wake, are answered at once.
#[tokio::test]
async fn a_stopped_machine_or_a_host_that_does_not_wake_is_answered_at_once() {
    let at = address(64);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let state = [
        sleeping(at, "hibernated"),
        host(
            "s",
            "a.example.test",
            Mode::Http,
            "stopped",
            8080,
            "wakes = true",
        ),
        host("n", "b.example.test", Mode::Http, "sleeping", 8080, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;
    for name in ["a.example.test", "b.example.test"] {
        let mut send = http(tls(at, name, &[b"http/1.1"]).await.unwrap()).await;
        let started = Instant::now();
        let (status, _) = get(&mut send, name, "/").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{name}");
        assert!(started.elapsed() < Duration::from_secs(2), "{name} at once");
    }
    ingress.stop().await;
}

use prost::Message as _;
use virtax_cluster::apply::{Answer, Outcome, Refusal};
use virtax_cluster::proto::nodes_server::{Nodes, NodesServer};
use virtax_cluster::proto::{
    HostDoesNotWake, NotHibernated, ProposeAnswer, ProposeRequest, WakeForHost, change,
};

/// What the fake control node answers a wake with.
#[derive(Clone, Copy)]
enum Answering {
    Wanted,
    NotHibernated,
    DoesNotWake,
}

/// A control node's Nodes service that takes wakes and nothing else.
#[derive(Clone)]
struct FakeNodes {
    asked: Arc<std::sync::Mutex<Vec<WakeForHost>>>,
    answering: Answering,
}

#[tonic::async_trait]
impl Nodes for FakeNodes {
    async fn propose(
        &self,
        request: tonic::Request<ProposeRequest>,
    ) -> Result<tonic::Response<ProposeAnswer>, tonic::Status> {
        let Some(change::Change::WakeForHost(wake)) =
            request.into_inner().change.and_then(|change| change.change)
        else {
            return Err(tonic::Status::unimplemented("only wakes here"));
        };
        self.asked.lock().unwrap().push(wake.clone());
        let refused = |code: tonic::Code, detail_type: &str, detail: Vec<u8>| {
            Outcome::Refused(Refusal {
                code: code as i32,
                reason: String::from("refused"),
                detail_type: detail_type.to_owned(),
                detail,
            })
        };
        let outcome = match self.answering {
            Answering::Wanted => Outcome::Done(Answer {
                type_name: String::from("virtax.cluster.Wanted"),
                bytes: Vec::new(),
            }),
            Answering::NotHibernated => refused(
                tonic::Code::FailedPrecondition,
                "virtax.cluster.NotHibernated",
                NotHibernated {
                    machine: wake.machine,
                }
                .encode_to_vec(),
            ),
            Answering::DoesNotWake => refused(
                tonic::Code::PermissionDenied,
                "virtax.cluster.HostDoesNotWake",
                HostDoesNotWake {
                    host: wake.host,
                    machine: wake.machine,
                }
                .encode_to_vec(),
            ),
        };
        Ok(tonic::Response::new(ProposeAnswer {
            at: 1,
            outcome: serde_json::to_vec(&outcome).unwrap(),
        }))
    }
}

fn control_node(at: Ipv4Addr, answering: Answering) -> Arc<std::sync::Mutex<Vec<WakeForHost>>> {
    let asked = Arc::default();
    let nodes = FakeNodes {
        asked: Arc::clone(&asked),
        answering,
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(NodesServer::new(nodes))
            .serve(SocketAddr::new(
                IpAddr::V4(at),
                virtax_cluster::ports::NODES,
            )),
    );
    asked
}

fn woken(asked: &std::sync::Mutex<Vec<WakeForHost>>) -> Vec<(String, String)> {
    asked
        .lock()
        .unwrap()
        .iter()
        .map(|wake| (wake.host.clone(), wake.machine.clone()))
        .collect()
}

/// Several connections for a hibernated machine's host that wakes make one
/// wake of it, proposed to the control node; each is held and goes on once
/// the machine runs.
#[tokio::test]
async fn several_connections_ask_the_control_node_once_and_go_on_when_the_machine_runs() {
    let (at, control) = (address(65), address(66));
    let asked = control_node(control, Answering::Wanted);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let echo = echo_http(at, "woken").await;
    let ingress = Ingress::with_control(
        at,
        control,
        &waking_state(at, &made, Mode::Http, echo, "hibernated"),
    )
    .await;
    let mut held = Vec::new();
    for _ in 0..3 {
        let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
        held.push(tokio::spawn(async move {
            get(&mut send, "a.example.test", "/").await
        }));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        woken(&asked),
        vec![(String::from("w"), String::from("sleeping"))],
        "one wake for the three connections"
    );
    assert!(held.iter().all(|one| !one.is_finished()));
    ingress.change(&waking_state(at, &made, Mode::Http, echo, "running"));
    for one in held {
        let (status, body) = tokio::time::timeout(PATIENCE, one).await.unwrap().unwrap();
        assert_eq!(status, StatusCode::OK);
        assert!(body.starts_with("woken\n"), "{body}");
    }
    assert_eq!(woken(&asked).len(), 1);
    ingress.stop().await;
}

/// A machine the cluster says is waking already: the connection is held as
/// for any wake, and goes on once it runs.
#[tokio::test]
async fn a_machine_waking_already_holds_the_connection_until_it_runs() {
    let (at, control) = (address(67), address(68));
    let asked = control_node(control, Answering::NotHibernated);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let echo = echo_http(at, "woken").await;
    let ingress = Ingress::with_control(
        at,
        control,
        &waking_state(at, &made, Mode::Http, echo, "hibernated"),
    )
    .await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let one = tokio::spawn(async move { get(&mut send, "a.example.test", "/").await });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(woken(&asked).len(), 1);
    assert!(!one.is_finished(), "held");
    ingress.change(&waking_state(at, &made, Mode::Http, echo, "running"));
    let (status, _) = tokio::time::timeout(PATIENCE, one).await.unwrap().unwrap();
    assert_eq!(status, StatusCode::OK);
    ingress.stop().await;
}

/// A wake the cluster refuses leaves the machine as it is, and the held
/// connection is answered as for a machine that does not answer, at once.
#[tokio::test]
async fn a_wake_the_cluster_refuses_is_answered_502_at_once() {
    let (at, control) = (address(69), address(70));
    let asked = control_node(control, Answering::DoesNotWake);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let ingress = Ingress::with_control(
        at,
        control,
        &waking_state(at, &made, Mode::Http, 8080, "hibernated"),
    )
    .await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let started = Instant::now();
    let (status, _) = get(&mut send, "a.example.test", "/").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let waited = started.elapsed();
    assert!(waited < Duration::from_secs(3), "{waited:?}");
    assert_eq!(woken(&asked).len(), 1);
    ingress.stop().await;
}

/// A host that wakes whose machine is hibernated, and wanted running, so
/// that its wake goes on for as long as a test needs it.
fn waking_long(at: Ipv4Addr, made: &Made, mode: Mode, port: u16) -> String {
    waking_state(at, made, mode, port, "hibernated").replace(
        r#"phase = "hibernated""#,
        "phase = \"hibernated\"\n        wanted = \"running\"",
    )
}

/// The ClientHello a caller sends for the name, as bytes.
fn client_hello(name: &str) -> Vec<u8> {
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Anything))
        .with_no_client_auth();
    let mut connection = rustls::ClientConnection::new(
        Arc::new(config),
        ServerName::try_from(name.to_owned()).unwrap(),
    )
    .unwrap();
    let mut hello = Vec::new();
    while connection.wants_write() {
        connection.write_tls(&mut hello).unwrap();
    }
    hello
}

/// As many callers as a host holds send their hello, are held, and leave.
async fn as_many_as_are_held_leave(at: Ipv4Addr) {
    let hello = client_hello("a.example.test");
    let mut callers = Vec::new();
    for _ in 0..256 {
        let mut caller = TcpStream::connect((at, 443)).await.unwrap();
        caller.write_all(&hello).await.unwrap();
        callers.push(caller);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(callers);
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// A caller of a pass host that leaves while it is held gives its place
/// back: once as many as are held have left, the next is held still.
#[tokio::test]
async fn pass_callers_that_leave_while_held_give_their_places_back() {
    let at = address(95);
    let made = certificate(&["a.example.test"]);
    let echo = echo_tls(at, &made).await;
    let ingress = Ingress::start(at, &waking_long(at, &made, Mode::Pass, echo)).await;
    as_many_as_are_held_leave(at).await;
    let connecting = tokio::spawn(async move { tls(at, "a.example.test", &[]).await });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !connecting.is_finished(),
        "the next caller is held while the machine wakes"
    );
    ingress.change(&waking_state(at, &made, Mode::Pass, echo, "running"));
    let stream = tokio::time::timeout(PATIENCE, connecting)
        .await
        .unwrap()
        .unwrap()
        .expect("the machine answers the held connection");
    assert_eq!(shown(&stream), made.der, "the machine's own certificate");
    ingress.stop().await;
}

/// A caller of a tls host that leaves while it is held gives its place
/// back: once as many as are held have left, the next is held still. A tls
/// host's caller is held once its handshake is done.
#[tokio::test]
async fn tls_callers_that_leave_while_held_give_their_places_back() {
    let at = address(96);
    let made = certificate(&["a.example.test"]);
    let echo = echo_raw(at).await;
    let ingress = Ingress::start(at, &waking_long(at, &made, Mode::Tls, echo)).await;
    let mut callers = Vec::new();
    for _ in 0..256 {
        callers.push(tls(at, "a.example.test", &[]).await.unwrap());
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(callers);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut stream = tls(at, "a.example.test", &[]).await.unwrap();
    stream.write_all(b"ping").await.unwrap();
    let answered = tokio::spawn(async move {
        let mut ping = [0u8; 4];
        stream.read_exact(&mut ping).await.map(|_| ping)
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !answered.is_finished(),
        "the next caller is held while the machine wakes"
    );
    ingress.change(&waking_state(at, &made, Mode::Tls, echo, "running"));
    let ping = tokio::time::timeout(PATIENCE, answered)
        .await
        .unwrap()
        .unwrap()
        .expect("the held connection is answered");
    assert_eq!(&ping, b"ping");
    ingress.stop().await;
}

/// A tls host's connection reaches its machine, and wakes it, only once
/// its TLS handshake is done: a ClientHello alone wakes nothing.
#[tokio::test]
async fn a_client_hello_alone_to_a_tls_host_wakes_nothing() {
    let (at, control) = (address(98), address(100));
    let asked = control_node(control, Answering::Wanted);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let echo = echo_raw(at).await;
    let ingress = Ingress::with_control(
        at,
        control,
        &waking_state(at, &made, Mode::Tls, echo, "hibernated"),
    )
    .await;
    let mut hellos = Vec::new();
    for _ in 0..8 {
        let mut caller = TcpStream::connect((at, 443)).await.unwrap();
        caller
            .write_all(&client_hello("a.example.test"))
            .await
            .unwrap();
        hellos.push(caller);
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        woken(&asked),
        Vec::new(),
        "a ClientHello alone wakes nothing"
    );
    let _shaken = tls(at, "a.example.test", &[]).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        woken(&asked),
        vec![(String::from("w"), String::from("sleeping"))],
        "a finished handshake wakes it"
    );
    drop(hellos);
    ingress.stop().await;
}

/// A caller of a pass host that sends more after its hello is still held,
/// and the machine gets all it sent once it runs.
#[tokio::test]
async fn a_held_pass_caller_that_sends_more_after_its_hello_reaches_the_machine_with_all_of_it() {
    let at = address(97);
    let made = certificate(&["a.example.test"]);
    let echo = echo_raw(at).await;
    let ingress = Ingress::start(at, &waking_long(at, &made, Mode::Pass, echo)).await;
    let mut sent = client_hello("a.example.test");
    sent.extend_from_slice(b"and more after the hello");
    let mut caller = TcpStream::connect((at, 443)).await.unwrap();
    caller.write_all(&sent).await.unwrap();
    let mut back = vec![0u8; sent.len()];
    let mut early = [0u8; 1];
    assert!(
        tokio::time::timeout(Duration::from_secs(2), caller.read(&mut early))
            .await
            .is_err(),
        "the caller is held while the machine wakes"
    );
    ingress.change(&waking_state(at, &made, Mode::Pass, echo, "running"));
    tokio::time::timeout(PATIENCE, caller.read_exact(&mut back))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(back, sent, "the machine got the hello and what came after");
    ingress.stop().await;
}

/// What a machine's worker says while it wakes it, its memory being brought
/// from the pool for 8 s and its words changed every second, is the wake
/// going on: every connection held for it is carried to the machine once it
/// runs. One whose wake is given up (the machine no longer wanted running)
/// is answered at once.
#[tokio::test]
async fn connections_held_while_a_machines_memory_is_brought_are_carried_to_it() {
    let at = address(106);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let echo = echo_http(at, "woken").await;
    let bringing = |words: &str| {
        waking_long(at, &made, Mode::Http, echo).replace(
            "wanted = \"running\"",
            &format!(
                "wanted = \"running\"\n        waiting = {}",
                toml::Value::String(words.to_owned())
            ),
        )
    };
    let ingress = Ingress::start(
        at,
        &bringing("its memory is being brought from the pool: 0.0 of 8.0 GiB"),
    )
    .await;
    let mut held = Vec::new();
    for at_ in 0..3 {
        let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
        held.push(tokio::spawn(async move {
            get(&mut send, "a.example.test", &format!("/held{at_}")).await
        }));
    }
    for second in 1..=8 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        ingress.change(&bringing(&format!(
            "its memory is being brought from the pool: {second}.0 of 8.0 GiB"
        )));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        held.iter().all(|one| !one.is_finished()),
        "held while the memory is brought"
    );
    ingress.change(&waking_state(at, &made, Mode::Http, echo, "running"));
    for one in held {
        let (status, body) = tokio::time::timeout(PATIENCE, one).await.unwrap().unwrap();
        assert_eq!(status, StatusCode::OK);
        assert!(body.starts_with("woken\n/held"), "{body}");
    }

    // Hibernated again, and a new wake of it, its memory being brought.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    ingress.change(&bringing(
        "its memory is being brought from the pool: 0.0 of 8.0 GiB",
    ));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let given_up = tokio::spawn(async move { get(&mut send, "a.example.test", "/given-up").await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!given_up.is_finished(), "held while it wakes");
    let started = Instant::now();
    ingress.change(&waking_state(at, &made, Mode::Http, echo, "hibernated"));
    let (status, _) = tokio::time::timeout(PATIENCE, given_up)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "a wake given up is answered at once"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    ingress.stop().await;
}
