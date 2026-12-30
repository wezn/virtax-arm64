//! vx carries much both ways at once: what a command writes as it reads, and
//! what a tunnel's far end sends back as it is sent, and what a machine's
//! serial port writes as it is typed into, is taken while vx waits for room
//! to send more, so neither direction holds up the other.

use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming, async_trait};
use virtax_control_api::inside as i;
use virtax_control_api::machine as m;

/// How much is sent each way: far more than every queue and window on the way
/// holds.
const SENT: usize = 32 << 20;

/// What an exec's command writes before it reads anything.
const FIRST: usize = 64 << 20;

#[derive(Clone)]
struct Echo;

#[async_trait]
impl i::inside_server::Inside for Echo {
    /// A command that writes [`FIRST`] bytes before it reads, then what it
    /// reads as it reads it, and ends with 0 once its input has ended: it
    /// reads nothing while what it wrote is not taken.
    async fn exec(
        &self,
        request: Request<Streaming<i::ExecRequest>>,
    ) -> Result<Response<BoxStream<i::Written>>, Status> {
        let mut typed = request.into_inner();
        let (sender, receiver) = mpsc::channel(2);
        tokio::spawn(async move {
            for _ in 0..FIRST / (64 * 1024) {
                let first = i::written::Written::Output(vec![b'w'; 64 * 1024]);
                if sender
                    .send(Ok(i::Written {
                        written: Some(first),
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            while let Ok(Some(message)) = typed.message().await {
                let Some(i::exec_request::Request::Typed(i::Typed { typed: Some(typed) })) =
                    message.request
                else {
                    continue;
                };
                let said = match typed {
                    i::typed::Typed::Bytes(bytes) => i::written::Written::Output(bytes),
                    i::typed::Typed::End(_) => i::written::Written::Exited(i::Exited {
                        exited: Some(i::exited::Exited::Code(0)),
                    }),
                    _ => continue,
                };
                let ended = matches!(said, i::written::Written::Exited(_));
                if sender
                    .send(Ok(i::Written {
                        written: Some(said),
                    }))
                    .await
                    .is_err()
                    || ended
                {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    /// A far end that sends back what it is sent as it is sent it, and ends
    /// what it sends once the caller has.
    async fn tunnel(
        &self,
        request: Request<Streaming<i::TunnelRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        let mut sent = request.into_inner();
        let (sender, receiver) = mpsc::channel(2);
        tokio::spawn(async move {
            while let Ok(Some(message)) = sent.message().await {
                let Some(i::tunnel_request::Request::Chunk(chunk)) = message.request else {
                    continue;
                };
                let ended = chunk.ended;
                if sender.send(Ok(chunk)).await.is_err() || ended {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

#[async_trait]
impl m::machine_server::Machine for Echo {
    /// A serial port that writes [`FIRST`] bytes before it reads, then writes
    /// back what is typed into it as it is typed, and closes once [`SENT`]
    /// bytes have come back: a console has no end of what is typed.
    async fn console(
        &self,
        request: Request<Streaming<m::ConsoleRequest>>,
    ) -> Result<Response<BoxStream<m::Chunk>>, Status> {
        let mut typed = request.into_inner();
        let (sender, receiver) = mpsc::channel(2);
        let opening = typed.message().await?;
        // A serial port that reads nothing more and writes nothing: what is
        // typed into it fills every queue on the way and stays there.
        if matches!(opening.and_then(|message| message.request), Some(m::console_request::Request::Machine(machine)) if machine == "m-still")
        {
            tokio::spawn(async move {
                let _typed = typed;
                sender.closed().await;
            });
            return Ok(Response::new(Box::pin(ReceiverStream::new(receiver))));
        }
        tokio::spawn(async move {
            for _ in 0..FIRST / (64 * 1024) {
                let first = m::Chunk {
                    bytes: vec![b'w'; 64 * 1024],
                };
                if sender.send(Ok(first)).await.is_err() {
                    return;
                }
            }
            let mut back = 0;
            while let Ok(Some(message)) = typed.message().await {
                let Some(m::console_request::Request::Typed(chunk)) = message.request else {
                    continue;
                };
                back += chunk.bytes.len();
                if sender.send(Ok(chunk)).await.is_err() || back >= SENT {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

const API: Ipv4Addr = Ipv4Addr::new(127, 93, 0, 1);

async fn serve() {
    static SERVED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    SERVED
        .get_or_init(|| async {
            let listener = TcpListener::bind(SocketAddr::from((API, 7400)))
                .await
                .expect("a loopback address to listen on");
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Runtime::new().expect("a runtime");
                runtime.block_on(async move {
                    let listener = TcpListener::from_std(listener.into_std().expect("std"))
                        .expect("the listener again");
                    tonic::transport::Server::builder()
                        .add_service(i::inside_server::InsideServer::new(Echo))
                        .add_service(m::machine_server::MachineServer::new(Echo))
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .expect("the stand-in serves");
                });
            });
        })
        .await;
}

/// Runs vx with `args`, sends it [`SENT`] bytes on its standard input and
/// takes all it writes: how it exited and how many bytes it wrote.
async fn carried(args: &[&str]) -> (Option<i32>, usize) {
    serve().await;
    let home = std::env::temp_dir().join(format!("vx-both-ways-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
        .args(args)
        .env("VIRTAX_API", API.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("vx runs");
    let mut input = child.stdin.take().expect("its input");
    let mut output = child.stdout.take().expect("its output");
    let writing = tokio::spawn(async move {
        let piece = vec![b'v'; 64 * 1024];
        for _ in 0..SENT / piece.len() {
            if input.write_all(&piece).await.is_err() {
                return;
            }
        }
    });
    let reading = tokio::spawn(async move {
        let mut taken = 0;
        let mut buffer = vec![0; 64 * 1024];
        while let Ok(read) = output.read(&mut buffer).await {
            if read == 0 {
                break;
            }
            taken += read;
        }
        taken
    });
    let exited = tokio::time::timeout(Duration::from_secs(60), child.wait())
        .await
        .expect("vx ends once all has gone both ways, and does not stand still")
        .expect("vx's end");
    writing.await.expect("the writer");
    (exited.code(), reading.await.expect("the reader"))
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exec_whose_command_writes_before_it_reads_carries_all_both_ways() {
    let (exited, taken) = carried(&[
        "machine",
        "exec",
        "m-1",
        "--no-terminal",
        "--input",
        "--",
        "cat",
    ])
    .await;
    assert_eq!((exited, taken), (Some(0), FIRST + SENT));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tunnel_whose_far_end_sends_back_as_it_is_sent_carries_all_both_ways() {
    let (exited, taken) = carried(&["machine", "tunnel", "m-1", "80"]).await;
    assert_eq!((exited, taken), (Some(0), SENT));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_console_whose_serial_port_writes_before_it_reads_carries_all_both_ways() {
    let (exited, taken) = carried(&["machine", "console", "m-1"]).await;
    assert_eq!((exited, taken), (Some(0), FIRST + SENT));
}

/// A console whose serial port reads nothing, given more than every queue on
/// the way holds: vx still sees an interrupt, and ends with 130 at once.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_console_whose_typing_waits_for_room_still_ends_on_an_interrupt() {
    serve().await;
    let home = std::env::temp_dir().join(format!("vx-both-ways-still-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
        .args(["machine", "console", "m-still"])
        .env("VIRTAX_API", API.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("vx runs");
    let mut input = child.stdin.take().expect("its input");
    let writing = tokio::spawn(async move {
        let piece = vec![b'v'; 64 * 1024];
        for _ in 0..SENT / piece.len() {
            if input.write_all(&piece).await.is_err() {
                return;
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id().expect("a pid")).expect("a pid"));
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).expect("the signal is sent");
    let exited = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("vx sees the interrupt while what is typed waits for room")
        .expect("vx's end");
    writing.abort();
    assert_eq!(exited.code(), Some(130));
}
