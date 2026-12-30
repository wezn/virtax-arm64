//! A tunnel that breaks before the machine's end has ended what it sends
//! resets the local connection, never ends it, and vx says it failed when it
//! fails; one whose machine's end ends cleanly ends the connection, as ever.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming, async_trait};
use virtax_control_api::inside as i;

/// The port asked for that the fake breaks; any other it ends cleanly.
const BROKEN: u16 = 81;
const CLEAN: u16 = 82;

fn chunk(bytes: &[u8], ended: bool) -> Result<i::Chunk, Status> {
    Ok(i::Chunk {
        bytes: bytes.to_vec(),
        ended,
        cut: false,
    })
}

#[derive(Clone)]
struct Fake;

#[async_trait]
impl i::inside_server::Inside for Fake {
    async fn tunnel(
        &self,
        request: Request<Streaming<i::TunnelRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        let mut sent = request.into_inner();
        let port = match sent.message().await?.and_then(|first| first.request) {
            Some(i::tunnel_request::Request::Start(start)) => match start.to {
                Some(i::tunnel_start::To::Port(port)) => port.port,
                _ => 0,
            },
            _ => 0,
        };
        let (answer, answers) = tokio::sync::mpsc::channel::<Result<i::Chunk, Status>>(4);
        tokio::spawn(async move {
            if port == u32::from(BROKEN) {
                // Half of what the service sends, and then the tunnel breaks.
                let _ = answer.send(chunk(b"half", false)).await;
                let _ = answer
                    .send(Err(Status::unavailable("the connection broke")))
                    .await;
                return;
            }
            // As init with halves: all of it, the end said, and the answers
            // open until what the caller sends is over.
            let _ = answer.send(chunk(b"whole", false)).await;
            let _ = answer.send(chunk(b"", true)).await;
            while let Ok(Some(_)) = sent.message().await {}
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(answers),
        )))
    }
}

async fn serve(last: u8) -> Ipv4Addr {
    let api = Ipv4Addr::new(127, 92, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((api, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(i::inside_server::InsideServer::new(Fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    api
}

/// vx, against the API at API, listening on LISTENED for the machine's PORT, and what it writes to
/// standard error, line by line.
async fn listening(
    api: Ipv4Addr,
    port: u16,
    listened: SocketAddr,
) -> (
    tokio::process::Child,
    tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStderr>>,
) {
    let home = std::env::temp_dir().join(format!("vx-tunnel-broken-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
        .args([
            "machine",
            "tunnel",
            "m-1",
            &port.to_string(),
            "--listen",
            &listened.to_string(),
        ])
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("vx runs");
    let errors = tokio::io::BufReader::new(child.stderr.take().expect("its errors")).lines();
    for _ in 0..400 {
        if let Ok(probe) = TcpStream::connect(listened).await {
            drop(probe);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (child, errors)
}

fn at(last: u8, port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 92, 1, last)), port)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tunnel_that_breaks_resets_the_connection_and_is_said_to_have_failed() {
    let api = serve(1).await;
    let (mut vx, mut errors) = listening(api, BROKEN, at(2, 7612)).await;
    let mut program = TcpStream::connect(at(2, 7612)).await.expect("a connection");
    let mut half = [0; 4];
    tokio::time::timeout(Duration::from_secs(10), program.read_exact(&mut half))
        .await
        .expect("what was sent, in time")
        .expect("what was sent");
    assert_eq!(&half, b"half");
    let mut rest = [0; 16];
    let after = tokio::time::timeout(Duration::from_secs(1), program.read(&mut rest))
        .await
        .expect("the connection over within a second of the break");
    assert_eq!(
        after.as_ref().map_err(std::io::Error::kind).copied(),
        Err(std::io::ErrorKind::ConnectionReset),
        "a broken tunnel is a reset, never an end: {after:?}"
    );
    // Said while the program still holds its connection open.
    let said = tokio::time::timeout(Duration::from_secs(1), async {
        while let Ok(Some(line)) = errors.next_line().await {
            if line.contains("a tunnel failed") {
                return Some(line);
            }
        }
        None
    })
    .await
    .expect("the failure said within a second of it");
    assert!(said.is_some_and(|line| line.contains("the connection broke")));
    drop(program);
    let _ = vx.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tunnel_whose_machine_end_ends_cleanly_ends_the_connection() {
    let api = serve(2).await;
    let (mut vx, _errors) = listening(api, CLEAN, at(3, 7613)).await;
    let mut program = TcpStream::connect(at(3, 7613)).await.expect("a connection");
    let mut whole = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(10), program.read_to_end(&mut whole))
        .await
        .expect("the end, in time");
    assert!(read.is_ok(), "a clean end is an end: {read:?}");
    assert_eq!(whole, b"whole");
    let _ = vx.kill().await;
}
