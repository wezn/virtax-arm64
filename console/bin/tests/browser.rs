use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, async_trait};
use virtax_cluster::proof::Vouched;
use virtax_control_api::access as a;
use virtax_program::testing::{Running, loopback};

/// What each begin was told of its browser: the browser named, and what was
/// said of it.
/// The browser named, its vouch and the console's peer, as one begin was told.
type Told = (Option<String>, Option<String>, Option<String>);

static TOLD: Mutex<Vec<Told>> = Mutex::new(Vec::new());

#[derive(Clone)]
struct Control;

#[async_trait]
impl a::access_server::Access for Control {
    async fn begin(
        &self,
        request: Request<a::BeginRequest>,
    ) -> Result<Response<a::BeginAnswer>, Status> {
        let header = |name: &str| {
            request
                .metadata()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        TOLD.lock().expect("told").push((
            header("virtax-browser"),
            header("virtax-browser-vouch"),
            header("virtax-browser-via"),
        ));
        Ok(Response::new(a::BeginAnswer {
            attempt: "attempt-1".to_owned(),
            at: "https://provider.virtax.test/authorize".to_owned(),
        }))
    }

    async fn finish(&self, _: Request<a::FinishRequest>) -> Result<Response<a::Session>, Status> {
        Err(Status::unimplemented("not asked here"))
    }
}

async fn signed_in(running: &mut Running, at: SocketAddr, headers: &str) -> String {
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
    let request = format!(
        "POST /console/signIn HTTP/1.1\r\nHost: console\r\n{headers}Content-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("the console takes it");
    let mut answer = Vec::new();
    stream
        .read_to_end(&mut answer)
        .await
        .expect("the console answers");
    String::from_utf8_lossy(&answer)
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// The console hands control the browser a sign-in is begun for as the
/// ingress node named it, with what that node says of it, as they came; and
/// names none that no ingress node named, whatever X-Forwarded-For says.
#[tokio::test]
async fn a_sign_in_names_its_browser_with_what_the_console_says_of_it() {
    let host = loopback();
    let listener = TcpListener::bind(SocketAddr::new(host.into(), virtax_client::api::PORT))
        .await
        .expect("the control API's port on the test's own address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(a::access_server::AccessServer::new(Control))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let directory = tempfile::tempdir().expect("a directory");
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        "[common]\ncontrols = []\nranges = []\nkek = \"kek\"\nnode_key = \"node\"\n\n[own]\nname = \"ctl-0\"\nat = \"127.0.0.1\"\n",
    )
    .expect("the configuration is written");
    let key = virtax_cluster::configuration::Configuration::load(&config)
        .expect("the configuration reads")
        .common
        .node_key;
    let vouch = virtax_cluster::proof::Vouch::new(&key);
    let at = SocketAddr::new(host.into(), 7484);
    let mut console = Running::start_alone(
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

    let browser: IpAddr = "203.0.113.9".parse().expect("an address");
    let said = base64::engine::general_purpose::STANDARD_NO_PAD
        .encode(vouch.of(&Vouched::Browser(browser), SystemTime::now()));
    let named = format!("virtax-browser: {browser}\r\nvirtax-browser-vouch: {said}\r\n");
    for headers in [
        named.as_str(),
        "X-Forwarded-For: 192.0.2.1, 203.0.113.9\r\n",
        "virtax-browser: 203.0.113.9\r\n",
    ] {
        let status = signed_in(&mut console, at, headers).await;
        assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    }
    let told = TOLD.lock().expect("told").clone();
    assert_eq!(
        told,
        [
            (
                Some(browser.to_string()),
                Some(said),
                Some("127.0.0.1".to_owned())
            ),
            (None, None, None),
            (None, None, None),
        ],
        "the browser and its vouch as the ingress node gave them, with the console's own peer, and nothing of the caller's own"
    );
    assert!(console.stop().await.success());
}
