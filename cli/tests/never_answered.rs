//! Ctrl-C ends a command that calls into a machine at whatever moment it
//! comes, a call the machine never begins to answer too, with 130.
#![cfg(unix)]

use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming, async_trait};
use virtax_control_api::fs as f;
use virtax_control_api::inside as i;
use virtax_control_api::machine as m;

/// The calls the fake was asked, each by its name.
static ASKED: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

fn asked(name: &'static str) {
    ASKED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(name);
}

fn times(name: &str) -> usize {
    ASKED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|one| **one == name)
        .count()
}

/// Takes each call and never begins to answer it.
async fn never<T>(name: &'static str) -> Result<Response<T>, Status> {
    asked(name);
    std::future::pending().await
}

#[derive(Clone)]
struct Fake;

#[async_trait]
impl i::inside_server::Inside for Fake {
    async fn exec(
        &self,
        _: Request<Streaming<i::ExecRequest>>,
    ) -> Result<Response<BoxStream<i::Written>>, Status> {
        never("exec").await
    }

    async fn tunnel(
        &self,
        _: Request<Streaming<i::TunnelRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        never("tunnel").await
    }

    async fn logs(
        &self,
        request: Request<i::LogsRequest>,
    ) -> Result<Response<BoxStream<i::Line>>, Status> {
        let request = request.into_inner();
        // A followed log's first answer ends at once: vx asks again.
        if request.follow == Some(true) && request.tail != Some(0) {
            asked("logs, followed");
            return Ok(Response::new(Box::pin(tokio_stream::empty())));
        }
        never(if request.tail == Some(0) {
            "logs, again"
        } else {
            "logs"
        })
        .await
    }

    async fn call(
        &self,
        _: Request<Streaming<i::CallRequest>>,
    ) -> Result<Response<BoxStream<i::Chunk>>, Status> {
        never("call").await
    }
}

#[async_trait]
impl f::fs_server::Fs for Fake {
    async fn read(
        &self,
        _: Request<f::ReadRequest>,
    ) -> Result<Response<BoxStream<f::Read>>, Status> {
        never("read").await
    }

    async fn write(
        &self,
        _: Request<Streaming<f::WriteRequest>>,
    ) -> Result<Response<f::Entry>, Status> {
        never("write").await
    }

    async fn stat(&self, _: Request<f::StatRequest>) -> Result<Response<f::Entry>, Status> {
        never("stat").await
    }

    async fn list(
        &self,
        _: Request<f::ListRequest>,
    ) -> Result<Response<BoxStream<f::Entry>>, Status> {
        never("list").await
    }

    async fn mkdir(&self, _: Request<f::MkdirRequest>) -> Result<Response<f::Entry>, Status> {
        never("mkdir").await
    }

    async fn remove(
        &self,
        _: Request<f::RemoveRequest>,
    ) -> Result<Response<f::RemoveAnswer>, Status> {
        never("remove").await
    }

    async fn rename(&self, _: Request<f::RenameRequest>) -> Result<Response<f::Entry>, Status> {
        never("rename").await
    }

    async fn realpath(
        &self,
        _: Request<f::RealpathRequest>,
    ) -> Result<Response<f::RealpathAnswer>, Status> {
        never("realpath").await
    }
}

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn console(
        &self,
        _: Request<Streaming<m::ConsoleRequest>>,
    ) -> Result<Response<BoxStream<m::Chunk>>, Status> {
        never("console").await
    }
}

const API: Ipv4Addr = Ipv4Addr::new(127, 91, 0, 1);

async fn serve() {
    let listener = TcpListener::bind(SocketAddr::from((API, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(i::inside_server::InsideServer::new(Fake))
            .add_service(f::fs_server::FsServer::new(Fake))
            .add_service(m::machine_server::MachineServer::new(Fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
}

/// Runs WORDS until the fake has been asked NAME once more, interrupts it,
/// and gives how it ended, or None when it had not within a second.
async fn interrupted(words: &[&str], name: &'static str) -> Option<std::process::ExitStatus> {
    let before = times(name);
    let home = std::env::temp_dir().join(format!("vx-never-answered-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
        .args(words)
        .env("VIRTAX_API", API.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("vx runs");
    for _ in 0..800 {
        if times(name) > before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        times(name) > before,
        "{words:?}: the fake was never asked {name}"
    );
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id().expect("a pid")).expect("a pid"));
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).expect("the signal is sent");
    let ended = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
    ended.ok().map(|ended| ended.expect("vx's end"))
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupt_ends_each_call_into_a_machine_that_is_never_answered() {
    serve().await;
    let mut wrong = Vec::new();
    for (words, name) in [
        (&["machine", "call", "m-1", "notes", "Get"][..], "call"),
        (&["machine", "logs", "m-1"], "logs"),
        (&["machine", "logs", "m-1", "--follow"], "logs, again"),
        (&["machine", "tunnel", "m-1", "80"], "tunnel"),
        (&["machine", "exec", "m-1", "--", "true"], "exec"),
        (&["machine", "console", "m-1"], "console"),
        (&["machine", "fs", "read", "m-1", "/srv/notes.txt"], "read"),
        (
            &["machine", "fs", "write", "m-1", "/srv/notes.txt"],
            "write",
        ),
        (&["machine", "fs", "list", "m-1", "/srv"], "list"),
        (&["machine", "fs", "stat", "m-1", "/srv"], "stat"),
        (&["machine", "fs", "mkdir", "m-1", "/srv/new"], "mkdir"),
        (&["machine", "fs", "remove", "m-1", "/srv/old"], "remove"),
        (
            &["machine", "fs", "rename", "m-1", "/srv/a", "/srv/b"],
            "rename",
        ),
        (&["machine", "fs", "realpath", "m-1", "/srv"], "realpath"),
    ] {
        match interrupted(words, name).await {
            Some(ended) if ended.code() == Some(130) => {}
            ended => wrong.push(format!("{}: {ended:?}", words.join(" "))),
        }
    }
    assert!(
        wrong.is_empty(),
        "not ended with 130 within a second:\n{}",
        wrong.join("\n")
    );
}
