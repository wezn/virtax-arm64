//! A write whose input fails or is cut changes nothing in the machine, and
//! vx says so; an input that would block is waited for, never taken for its
//! end.
#![cfg(unix)]

use std::io::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::AsFd;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::process::Command;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming, async_trait};
use virtax_control_api::fs as f;

const CLI: &str = env!("CARGO_BIN_EXE_vx");
const BEFORE: usize = 3893;

/// The machine's file as a write left it, and how the last write ended.
#[derive(Default)]
struct Machine {
    file: Vec<u8>,
    ended: Option<&'static str>,
}

/// Control and init as far as a write goes: what arrives replaces the file
/// only once the write's stream ends; a stream cut before its end leaves the
/// file as it was.
#[derive(Clone)]
struct Fake(Arc<Mutex<Machine>>);

#[async_trait]
impl f::fs_server::Fs for Fake {
    async fn write(
        &self,
        request: Request<Streaming<f::WriteRequest>>,
    ) -> Result<Response<f::Entry>, Status> {
        let mut incoming = request.into_inner();
        let mut arrived = Vec::new();
        loop {
            match incoming.message().await {
                Ok(Some(f::WriteRequest {
                    request: Some(f::write_request::Request::Chunk(chunk)),
                })) => arrived.extend_from_slice(&chunk.bytes),
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(status) => {
                    self.0
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .ended = Some("cut");
                    return Err(status);
                }
            }
        }
        let size = u64::try_from(arrived.len()).expect("a size");
        let mut machine = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        machine.file = arrived;
        machine.ended = Some("whole");
        Ok(Response::new(f::Entry {
            name: b"notes.txt".to_vec(),
            path: b"/srv/notes.txt".to_vec(),
            size,
            ..Default::default()
        }))
    }
}

async fn serve(last: u8) -> (Ipv4Addr, Arc<Mutex<Machine>>) {
    let machine = Arc::new(Mutex::new(Machine {
        file: vec![b'k'; BEFORE],
        ended: None,
    }));
    let address = Ipv4Addr::new(127, 79, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((address, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(f::fs_server::FsServer::new(Fake(Arc::clone(&machine))))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    (address, machine)
}

fn home(name: &str) -> PathBuf {
    let home = std::env::temp_dir().join(format!("vx-fs-write-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    home
}

async fn vx(api: Ipv4Addr, words: &[&str], stdin: Stdio) -> Output {
    Command::new(CLI)
        .args(["machine", "fs", "write", "m-1", "/srv/notes.txt"])
        .args(words)
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", home("home"))
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .expect("vx to run")
}

/// How the write ended, once the stand-in has seen it end (or `None` when
/// no write came at all).
async fn ended(machine: &Mutex<Machine>) -> Option<&'static str> {
    for _ in 0..100 {
        if let Some(ended) = machine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended
        {
            return Some(ended);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_directory_given_as_input_is_refused_and_nothing_changes() {
    let (api, machine) = serve(1).await;
    let directory = home("given");
    let output = vx(
        api,
        &["--input", directory.to_str().expect("a path in UTF-8")],
        Stdio::null(),
    )
    .await;
    assert_ne!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stderr).to_lowercase().contains("directory"),
        "{}",
        text(&output.stderr)
    );
    assert!(
        !text(&output.stdout).contains("Wrote"),
        "{}",
        text(&output.stdout)
    );
    assert_eq!(ended(&machine).await, None, "no write was asked");
    assert_eq!(
        machine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .file
            .len(),
        BEFORE
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn standard_input_that_cannot_be_read_cuts_the_write_and_nothing_changes() {
    let (api, machine) = serve(2).await;
    let directory = std::fs::File::open(home("stdin")).expect("a directory opened");
    let output = vx(api, &[], Stdio::from(directory)).await;
    assert_ne!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stderr).contains("standard input cannot be read"),
        "{}",
        text(&output.stderr)
    );
    assert!(
        !text(&output.stdout).contains("Wrote"),
        "{}",
        text(&output.stdout)
    );
    let ended = ended(&machine).await;
    assert!(ended != Some("whole"), "the write was taken as whole");
    assert_eq!(
        machine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .file
            .len(),
        BEFORE
    );
}

/// 4,000 bytes in four parts, over a pipe vx reads as it comes.
async fn in_parts(api: Ipv4Addr, non_blocking: bool) -> Output {
    let (reader, mut writer) = std::io::pipe().expect("a pipe");
    if non_blocking {
        let flags =
            nix::fcntl::fcntl(reader.as_fd(), nix::fcntl::FcntlArg::F_GETFL).expect("its flags");
        let flags = nix::fcntl::OFlag::from_bits_truncate(flags) | nix::fcntl::OFlag::O_NONBLOCK;
        nix::fcntl::fcntl(reader.as_fd(), nix::fcntl::FcntlArg::F_SETFL(flags))
            .expect("non-blocking");
    }
    let writing = std::thread::spawn(move || {
        for part in 0..4u8 {
            writer
                .write_all(&[b'a' + part; 1000])
                .expect("a part written");
            std::thread::sleep(Duration::from_millis(300));
        }
    });
    let output = vx(api, &[], Stdio::from(std::os::fd::OwnedFd::from(reader))).await;
    writing.join().expect("the parts written");
    output
}

#[tokio::test(flavor = "multi_thread")]
async fn an_input_that_would_block_is_waited_for_and_written_whole() {
    let (api, machine) = serve(3).await;
    let output = in_parts(api, true).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains("Wrote 3.9 KiB"),
        "{}",
        text(&output.stdout)
    );
    assert_eq!(ended(&machine).await, Some("whole"));
    let file = machine
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .file
        .clone();
    assert_eq!(file.len(), 4000);
    assert_eq!(&file[3000..3003], b"ddd");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_input_over_a_pipe_is_written_whole() {
    let (api, machine) = serve(4).await;
    let output = in_parts(api, false).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(ended(&machine).await, Some("whole"));
    assert_eq!(
        machine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .file
            .len(),
        4000
    );
}
