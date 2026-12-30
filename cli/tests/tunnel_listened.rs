use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming, async_trait};
use virtax_control_api::inside as i;

/// What the fake was sent on each tunnel, in order: its bytes, an `ended`
/// or a `cut` said, the stream ending, or the stream failing.
static TOLD: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn note(what: String) {
    TOLD.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(what);
}

fn told() -> Vec<String> {
    TOLD.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

#[derive(Clone)]
struct Fake;

#[async_trait]
impl i::inside_server::Inside for Fake {
    async fn tunnel(
        &self,
        request: Request<Streaming<i::TunnelRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        // As init with halves, sending nothing: what the caller sends is
        // noted, and the answers stay open until the caller's side is over.
        let mut sent = request.into_inner();
        let (keep, answers) = tokio::sync::mpsc::channel::<Result<i::Chunk, Status>>(1);
        tokio::spawn(async move {
            let _keep = keep;
            loop {
                match sent.message().await {
                    Ok(Some(message)) => match message.request {
                        Some(i::tunnel_request::Request::Chunk(chunk)) if chunk.cut => {
                            note("cut".to_owned());
                        }
                        Some(i::tunnel_request::Request::Chunk(chunk)) if chunk.ended => {
                            note("ended".to_owned());
                        }
                        Some(i::tunnel_request::Request::Chunk(chunk)) => {
                            note(String::from_utf8_lossy(&chunk.bytes).into_owned());
                        }
                        Some(i::tunnel_request::Request::Start(_)) | None => {}
                    },
                    Ok(None) => return note("the stream ended".to_owned()),
                    Err(_) => return note("the stream failed".to_owned()),
                }
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(answers),
        )))
    }
}

const API: Ipv4Addr = Ipv4Addr::new(127, 85, 0, 1);
const LISTENED: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::new(127, 85, 0, 2)), 7611);

async fn serve() {
    let listener = TcpListener::bind(SocketAddr::from((API, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(i::inside_server::InsideServer::new(Fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
}

async fn listening() -> tokio::process::Child {
    let home = std::env::temp_dir().join("vx-tunnel-listened");
    let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
        .args([
            "machine",
            "tunnel",
            "m-1",
            "80",
            "--listen",
            &LISTENED.to_string(),
        ])
        .env("VIRTAX_API", API.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("vx runs");
    for _ in 0..200 {
        if TcpStream::connect(LISTENED).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    child
}

async fn seen(what: &str) -> Vec<String> {
    for _ in 0..200 {
        let told = told();
        if told.iter().any(|one| one == what) {
            return told;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    told()
}

/// A connection to --listen that is reset is a cut to the service, never
/// its end; one that ends what it sends is an end, said.
#[tokio::test(flavor = "multi_thread")]
async fn a_listened_connection_cut_short_is_a_failure_and_never_an_end() {
    serve().await;
    let mut vx = listening().await;
    TOLD.lock().unwrap().clear();

    let mut ended = TcpStream::connect(LISTENED).await.unwrap();
    ended.write_all(b"whole").await.unwrap();
    assert!(seen("whole").await.contains(&"whole".to_owned()));
    ended.shutdown().await.unwrap();
    let told = seen("ended").await;
    assert!(told.contains(&"ended".to_owned()), "{told:?}");
    assert!(!told.contains(&"cut".to_owned()), "{told:?}");
    TOLD.lock().unwrap().clear();

    let mut cut = TcpStream::connect(LISTENED).await.unwrap();
    cut.write_all(b"half").await.unwrap();
    assert!(seen("half").await.contains(&"half".to_owned()));
    cut.set_zero_linger().unwrap();
    drop(cut);
    let told = seen("cut").await;
    let after = told.iter().position(|one| one == "half").unwrap();
    assert_eq!(
        told[after..after + 2],
        ["half", "cut"],
        "a cut is said, and never an end: {told:?}"
    );
    assert!(!told[after..].contains(&"ended".to_owned()), "{told:?}");
    let _ = vx.kill().await;
}
