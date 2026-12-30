use std::io::{IsTerminal, Read, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use clap::Args;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax_client::Link;
use virtax_client::api::inside as api;
use virtax_client::api::inside::inside_client::InsideClient;

use virtax_program::LARGEST_CALL_INPUT;

use crate::Ran;
use crate::completion::{self, Thing};
use crate::cx::Cx;
use crate::failure::Failure;
use crate::inert::{Kept, inert};
use crate::json;
use crate::making;
use crate::out::{self, Out, Passed, Side, Status, Terminal, View};
use crate::system::{Interrupt, Signal, Signals};
use crate::words::{self, Inner, Services};

pub const EXEC_FAILED: u8 = 125;
pub const INTERRUPTED: u8 = 130;
const CHUNK: usize = 64 * 1024;

pub fn lost() -> Failure {
    Failure::unavailable("the connection to the machine was lost")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub columns: u16,
    pub rows: u16,
}

pub fn window() -> Option<Window> {
    if !(std::io::stdin().is_terminal() && std::io::stdout().is_terminal()) {
        return None;
    }
    let (terminal_size::Width(columns), terminal_size::Height(rows)) =
        terminal_size::terminal_size_of(std::io::stdout())
            .unwrap_or((terminal_size::Width(80), terminal_size::Height(24)));
    Some(Window { columns, rows })
}

pub use crate::system::Raw;

/// How long a read of standard input that would block waits before it is
/// tried again: an input that would block has not ended.
const WOULD_BLOCK_AGAIN: std::time::Duration = std::time::Duration::from_millis(10);

/// Reads standard input on a thread of its own, giving `each` what it reads
/// until `each` says no more: its pieces as they come, then its end (`None`),
/// or what kept it from being read. A read that would block, as one of a
/// non-blocking pipe between pieces, is waited out, never taken for the end;
/// one cut by a signal is tried again.
fn reading(mut each: impl FnMut(Option<std::io::Result<Vec<u8>>>) -> bool + Send + 'static) {
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin();
        let mut buffer = vec![0; CHUNK];
        loop {
            match stdin.read(&mut buffer) {
                Ok(0) => {
                    each(None);
                    break;
                }
                Ok(read) => {
                    if !each(Some(Ok(buffer.get(..read).unwrap_or_default().to_vec()))) {
                        break;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(WOULD_BLOCK_AGAIN);
                }
                Err(error) => {
                    each(Some(Err(error)));
                    break;
                }
            }
        }
    });
}

/// Standard input as keys and input to a command: its pieces, then its end,
/// which an input that cannot be read is taken for.
pub fn stdin() -> mpsc::Receiver<Vec<u8>> {
    let (sender, receiver) = mpsc::channel(16);
    reading(move |read| match read {
        Some(Ok(chunk)) => sender.blocking_send(chunk).is_ok(),
        Some(Err(_)) | None => false,
    });
    receiver
}

/// Standard input as the whole of what is sent: its pieces, then the channel
/// closed at its end, or what kept it from being read, which is never its end.
pub fn stdin_whole() -> mpsc::Receiver<std::io::Result<Vec<u8>>> {
    let (sender, receiver) = mpsc::channel(16);
    reading(move |read| match read {
        Some(read) => sender.blocking_send(read).is_ok(),
        None => false,
    });
    receiver
}

pub fn stderr(bytes: &[u8]) {
    let mut stderr = std::io::stderr().lock();
    let _ = stderr.write_all(bytes);
    let _ = stderr.flush();
}

const LINUX_SIGNALS: [&str; 31] = [
    "HUP", "INT", "QUIT", "ILL", "TRAP", "ABRT", "BUS", "FPE", "KILL", "USR1", "SEGV", "USR2",
    "PIPE", "ALRM", "TERM", "STKFLT", "CHLD", "CONT", "STOP", "TSTP", "TTIN", "TTOU", "URG",
    "XCPU", "XFSZ", "VTALRM", "PROF", "WINCH", "IO", "PWR", "SYS",
];

pub fn signalled(name: &str) -> u8 {
    let number = name.parse::<i32>().ok().or_else(|| {
        let upper = name.to_uppercase();
        let short = match upper.strip_prefix("SIG").unwrap_or(&upper) {
            "IOT" => "ABRT",
            "POLL" => "IO",
            other => other,
        };
        LINUX_SIGNALS
            .iter()
            .zip(1..)
            .find_map(|(known, number)| (*known == short).then_some(number))
    });
    exited(128 + number.unwrap_or(0))
}

pub fn exited(code: i32) -> u8 {
    u8::try_from(code.rem_euclid(256)).unwrap_or(u8::MAX)
}

#[derive(Args)]
pub struct Exec {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "the command and its arguments; put -- before them when one starts with -")]
    pub words: Vec<String>,
    #[arg(long, value_parser = words::pair, help = "a variable for this command, NAME=VALUE, over the machine's own; give it once for each")]
    pub env: Vec<(String, String)>,
    #[arg(long, help = "the directory it runs in")]
    pub cwd: Option<String>,
    #[arg(long, help = "the user it runs as")]
    pub user: Option<String>,
    #[arg(long, value_parser = words::span, help = "kill it when it has not ended by then")]
    pub timeout: Option<u64>,
    #[arg(
        long,
        help = "give it no terminal; it has one whenever vx's standard input and standard output are both a terminal, unless this is given"
    )]
    pub no_terminal: bool,
    #[arg(
        long,
        help = "without a terminal, send vx's standard input to the command; it gets none unless this is given"
    )]
    pub input: bool,
}

/// What an exec's loop has to send and the queue has no room for yet: a
/// key read, and before it the signals and resizes, in the order they came.
#[derive(Default)]
struct Waiting {
    first: std::collections::VecDeque<api::ExecRequest>,
    input: Option<api::ExecRequest>,
}

impl Waiting {
    fn any(&self) -> bool {
        !self.first.is_empty() || self.input.is_some()
    }

    fn next(&mut self) -> Option<api::ExecRequest> {
        self.first.pop_front().or_else(|| self.input.take())
    }
}

fn typed(typed: api::typed::Typed) -> api::ExecRequest {
    api::ExecRequest {
        request: Some(api::exec_request::Request::Typed(api::Typed {
            typed: Some(typed),
        })),
    }
}

fn sent_signal(signal: api::Signal) -> api::ExecRequest {
    typed(api::typed::Typed::Signal(signal.into()))
}

impl Exec {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        match self.exec(cx).await {
            Ok(code) => Ok(code),
            Err(failure) => {
                cx.out.problem(&failure);
                Ok(EXEC_FAILED)
            }
        }
    }

    async fn exec(self, cx: &mut Cx) -> Ran {
        let window = if self.no_terminal { None } else { window() };
        if self.words.is_empty() {
            return Err(Failure::invalid("give the command to run"));
        }
        let start = api::ExecRequest {
            request: Some(api::exec_request::Request::Start(api::ExecStart {
                machine: self.machine,
                exec: Some(api::Exec {
                    command: self.words,
                    cwd: self.cwd,
                    env: self.env.into_iter().collect(),
                    user: self.user,
                    terminal: window.map(|window| api::Terminal {
                        columns: window.columns.into(),
                        rows: window.rows.into(),
                    }),
                    timeout: self.timeout,
                    r#as: None,
                    keep: None,
                }),
            })),
        };
        let (sender, receiver) = mpsc::channel(16);
        sender.send(start).await.map_err(|_| lost())?;
        // Until the exec is open there is no command to pass an interrupt
        // to: it ends vx.
        let opened = async {
            Ok(cx
                .control()
                .await?
                .inside
                .exec(ReceiverStream::new(receiver))
                .await?
                .into_inner())
        };
        let Some(mut answers) = Interrupt::listen()?.before(opened).await? else {
            return Ok(INTERRUPTED);
        };
        let mut signals = Signals::listen(window)?;
        let raw = window.map(|_| Raw::enter()).transpose()?;
        let terminal = raw.is_some();
        let passing = if terminal {
            Terminal::Raw
        } else {
            Terminal::Kept
        };
        let mut output = Passed::to(Side::Stdout, passing);
        let mut errors = Passed::to(Side::Stderr, passing);
        let reads = terminal || self.input;
        let mut keys = if reads {
            stdin()
        } else {
            let _ = sender.send(typed(api::typed::Typed::End(true))).await;
            mpsc::channel(1).1
        };
        let mut typing = reads;
        // What waits for room in the queue: a key read, and signals and
        // resizes, which go first. Nothing waits in an arm's body, so what
        // comes back and the signals are taken while what is sent waits.
        let mut waiting = Waiting::default();
        loop {
            tokio::select! {
                key = keys.recv(), if typing && waiting.input.is_none() => {
                    waiting.input = Some(match key {
                        Some(bytes) => typed(api::typed::Typed::Bytes(bytes)),
                        None => {
                            typing = false;
                            typed(api::typed::Typed::End(true))
                        }
                    });
                }
                room = sender.reserve(), if waiting.any() => match room {
                    Ok(room) => {
                        if let Some(next) = waiting.next() {
                            room.send(next);
                        }
                    }
                    Err(_) => waiting = Waiting::default(),
                },
                signal = signals.next() => match signal {
                    Signal::Interrupt if terminal => {
                        drop(raw);
                        return Ok(INTERRUPTED);
                    }
                    Signal::Interrupt => {
                        waiting.first.push_back(sent_signal(api::Signal::Int));
                    }
                    Signal::Terminate if terminal => {
                        drop(raw);
                        return Ok(signalled("TERM"));
                    }
                    Signal::Terminate => {
                        waiting.first.push_back(sent_signal(api::Signal::Term));
                    }
                    Signal::Hangup if terminal => {
                        drop(raw);
                        return Ok(signalled("HUP"));
                    }
                    Signal::Hangup => {
                        waiting.first.push_back(sent_signal(api::Signal::Hup));
                    }
                    Signal::Resized if terminal => {
                        if let Some(now) = self::window() {
                            let resize = api::Resize { columns: now.columns.into(), rows: now.rows.into() };
                            waiting.first.push_back(typed(api::typed::Typed::Resize(resize)));
                        }
                    }
                    Signal::Resized => {}
                },
                answer = answers.message() => {
                    let written = match answer {
                        Ok(Some(written)) => written,
                        Ok(None) => return Err(lost()),
                        Err(status) => return Err(status.into()),
                    };
                    if cx.out.json {
                        cx.out.item(json::of(&written, "virtax.control.inside.Written"), View::Nothing);
                    }
                    match written.written {
                        Some(api::written::Written::Output(bytes)) if !cx.out.json => output.write(&bytes),
                        Some(api::written::Written::Errors(bytes)) if !cx.out.json => errors.write(&bytes),
                        Some(api::written::Written::Exited(exited)) => {
                            drop(raw);
                            return Ok(match exited.exited {
                                Some(api::exited::Exited::Code(code)) => self::exited(code),
                                Some(api::exited::Exited::Signal(name)) => signalled(&name),
                                None => 0,
                            });
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

#[derive(Args)]
pub struct Logs {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(
        long,
        help = "go on, printing each line as it is written, until interrupted"
    )]
    pub follow: bool,
    #[arg(long, help = "only this many of the last lines")]
    pub tail: Option<u32>,
}

impl Logs {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let mut request = api::LogsRequest {
            machine: self.machine,
            follow: self.follow.then_some(true),
            tail: self.tail,
        };
        let mut interrupt = Interrupt::listen()?;
        let Some(mut lines) = interrupt.before(logs(cx, &request)).await? else {
            return Ok(INTERRUPTED);
        };
        loop {
            tokio::select! {
                line = lines.message() => match line {
                    Ok(None) | Err(_) if self.follow => {
                        // A followed log goes on from now: what was written while it was away is not repeated.
                        request.tail = Some(0);
                        let again = async {
                            tokio::time::sleep(crate::cluster::FOLLOW_AGAIN_AFTER).await;
                            logs(cx, &request).await
                        };
                        match interrupt.before(again).await? {
                            Some(again) => lines = again,
                            None => return Ok(INTERRUPTED),
                        }
                    }
                    Err(status) => return Err(status.into()),
                    Ok(Some(line)) if cx.out.json => cx.out.item(json::of(&line, "virtax.control.inside.Line"), View::Nothing),
                    Ok(Some(line)) => {
                        let text = format!("{}\n", inert(&line.line, Kept::Line));
                        match line.stream() {
                            api::line::Stream::Output => out::write_out(text.as_bytes()),
                            api::line::Stream::Errors => stderr(text.as_bytes()),
                        }
                    }
                    Ok(None) => return Ok(0),
                },
                _ = interrupt.recv() => return Ok(INTERRUPTED),
            }
        }
    }
}

async fn logs(
    cx: &mut Cx,
    request: &api::LogsRequest,
) -> Result<tonic::Streaming<api::Line>, Failure> {
    Ok(cx
        .control()
        .await?
        .inside
        .logs(request.clone())
        .await?
        .into_inner())
}

pub fn listen(word: &str) -> Result<SocketAddr, String> {
    if let Ok(port) = word.parse::<u16>() {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
    }
    word.parse::<SocketAddr>()
        .map_err(|_| format!("'{word}' is not a port or ADDRESS:PORT"))
}

#[derive(Args)]
pub struct Tunnel {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "the port inside the machine")]
    pub port: u16,
    #[arg(
        long,
        value_parser = listen,
        help = "listen on this local port, or ADDRESS:PORT, and make each connection to it a tunnel; standard input and output are the connection, unless given"
    )]
    pub listen: Option<SocketAddr>,
}

fn tunnel_start(machine: &str, port: u16) -> api::TunnelRequest {
    api::TunnelRequest {
        request: Some(api::tunnel_request::Request::Start(api::TunnelStart {
            machine: machine.to_owned(),
            to: Some(api::tunnel_start::To::Port(api::Port {
                port: port.into(),
                address: None,
            })),
            halves: Some(true),
        })),
    }
}

/// What vx sends when what it sends a tunnel has ended (its standard input, or
/// a connection's reading side).
fn tunnel_ended() -> api::TunnelRequest {
    api::TunnelRequest {
        request: Some(api::tunnel_request::Request::Chunk(api::Chunk {
            bytes: Vec::new(),
            ended: true,
            cut: false,
        })),
    }
}

/// What vx sends when a read of a connection's own side fails: a cut, which
/// resets the machine's end, never an end; a unix socket has no reset, and
/// is closed, which its peer reads as an end.
fn tunnel_cut() -> api::TunnelRequest {
    api::TunnelRequest {
        request: Some(api::tunnel_request::Request::Chunk(api::Chunk {
            cut: true,
            ..Default::default()
        })),
    }
}

fn tunnel_chunk(bytes: Vec<u8>) -> api::TunnelRequest {
    api::TunnelRequest {
        request: Some(api::tunnel_request::Request::Chunk(api::Chunk {
            bytes,
            ended: false,
            cut: false,
        })),
    }
}

async fn carry(
    mut client: InsideClient<Link>,
    machine: String,
    port: u16,
    mut connection: TcpStream,
) -> Result<(), Failure> {
    let (sender, receiver) = mpsc::channel(16);
    sender
        .send(tunnel_start(&machine, port))
        .await
        .map_err(|_| lost())?;
    let mut answers = client
        .tunnel(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    let ended = std::sync::atomic::AtomicBool::new(false);
    let carried = {
        let ended = &ended;
        let (mut reader, mut writer) = connection.split();
        let up = async move {
            let mut buffer = vec![0; CHUNK];
            loop {
                match reader.read(&mut buffer).await {
                    Ok(0) => {
                        let _ = sender.send(tunnel_ended()).await;
                        break;
                    }
                    Err(_) => {
                        let _ = sender.send(tunnel_cut()).await;
                        break;
                    }
                    Ok(read) => {
                        let chunk = buffer.get(..read).unwrap_or_default().to_vec();
                        if sender.send(tunnel_chunk(chunk)).await.is_err() {
                            break;
                        }
                    }
                }
            }
        };
        let down = async move {
            while let Some(chunk) = answers.message().await? {
                // The machine's end has ended what it sends: so does this
                // connection's, and what it still sends goes on.
                if chunk.ended {
                    ended.store(true, std::sync::atomic::Ordering::Relaxed);
                    let _ = writer.shutdown().await;
                    continue;
                }
                if writer.write_all(&chunk.bytes).await.is_err() {
                    break;
                }
            }
            let _ = writer.shutdown().await;
            Ok::<_, Failure>(())
        };
        tokio::pin!(up, down);
        // A tunnel that fails is over at once: what the connection still
        // sends is not waited for.
        tokio::select! {
            carried = &mut down => match carried {
                Ok(()) => {
                    up.await;
                    Ok(())
                }
                failed => failed,
            },
            () = &mut up => down.await,
        }
    };
    if carried.is_err() && !ended.load(std::sync::atomic::Ordering::Relaxed) {
        // Broken before the machine's end has ended what it sends: the
        // connection is reset, never ended (SO_LINGER at 0, then closed; on
        // Windows the same makes closesocket an abortive close, a reset too).
        let _ = connection.set_zero_linger();
    }
    drop(connection);
    carried
}

impl Tunnel {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        match self.listen {
            None => self.connection(cx).await,
            Some(at) => self.listening(cx, at).await,
        }
    }

    async fn connection(self, cx: &mut Cx) -> Ran {
        let (sender, receiver) = mpsc::channel(16);
        sender
            .send(tunnel_start(&self.machine, self.port))
            .await
            .map_err(|_| lost())?;
        let mut interrupt = Interrupt::listen()?;
        let opened = async {
            Ok(cx
                .control()
                .await?
                .inside
                .tunnel(ReceiverStream::new(receiver))
                .await?
                .into_inner())
        };
        let Some(mut answers) = interrupt.before(opened).await? else {
            return Ok(INTERRUPTED);
        };
        let mut sender = Some(sender);
        let mut keys = stdin();
        let mut output = Passed::to(Side::Stdout, Terminal::Kept);
        // What was read and waits for room in the queue, and whether it is
        // the end of what is sent. Nothing waits in an arm's body, so what
        // comes back and Ctrl-C are taken while what is sent waits.
        let mut waiting: Option<(api::TunnelRequest, bool)> = None;
        let mut read_all = false;
        loop {
            let room_for = sender.clone().filter(|_| waiting.is_some());
            let wants_room = room_for.is_some();
            tokio::select! {
                key = keys.recv(), if sender.is_some() && waiting.is_none() && !read_all => {
                    waiting = Some(match key {
                        Some(bytes) => (tunnel_chunk(bytes), false),
                        // Standard input has ended: so does what is sent, and
                        // what the machine's end sends goes on arriving.
                        None => {
                            read_all = true;
                            (tunnel_ended(), true)
                        }
                    });
                }
                room = async move { room_for.expect("a sender while something waits").reserve_owned().await }, if wants_room => match room {
                    Ok(room) => {
                        if let Some((next, last)) = waiting.take() {
                            room.send(next);
                            if last {
                                sender = None;
                            }
                        }
                    }
                    Err(_) => {
                        waiting = None;
                        sender = None;
                    }
                },
                answer = answers.message() => match answer? {
                    Some(chunk) if cx.out.json => {
                        cx.out.item(json::of(&chunk, "virtax.control.inside.Chunk"), View::Nothing);
                        if chunk.ended {
                            crate::system::end_stdout();
                        }
                    }
                    // The machine's end has ended what it sends: standard
                    // output ends, and what is still typed goes on.
                    Some(chunk) if chunk.ended => {
                        drop(std::mem::replace(&mut output, Passed::to(Side::Stdout, Terminal::Raw)));
                        crate::system::end_stdout();
                    }
                    Some(chunk) => output.write(&chunk.bytes),
                    None => return Ok(0),
                },
                _ = interrupt.recv() => return Ok(INTERRUPTED),
            }
        }
    }

    async fn listening(self, cx: &mut Cx, at: SocketAddr) -> Ran {
        let listener = TcpListener::bind(at).await.map_err(|error| {
            Failure::unavailable(format!("vx cannot listen there: {error}"))
                .detail("listen", at.to_string())
        })?;
        let bound = listener.local_addr().unwrap_or(at);
        let mut interrupt = Interrupt::listen()?;
        let connected = async { Ok(cx.control().await?.inside.clone()) };
        let Some(client) = interrupt.before(connected).await? else {
            return Ok(INTERRUPTED);
        };
        let out: Out = cx.out;
        out.status(
            Status::Doing,
            &format!(
                "Listening on {bound} for the port {} of the machine {}; Ctrl-C to stop",
                self.port, self.machine
            ),
        );
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((connection, _)) => {
                        let (client, machine, port) = (client.clone(), self.machine.clone(), self.port);
                        tokio::spawn(async move {
                            if let Err(failure) = carry(client, machine, port, connection).await {
                                out.status(Status::Warning, &format!("a tunnel failed: {}", failure.reason));
                            }
                        });
                    }
                    Err(error) => out.status(Status::Warning, &format!("a connection could not be taken: {error}")),
                },
                _ = interrupt.recv() => return Ok(INTERRUPTED),
            }
        }
    }
}

#[derive(Args)]
#[command(
    long_about = "Call an operation of a guest service the machine has\n\n\
                  All of standard input, read to its end, is one message, whatever its size: empty standard input, \
                  or none, is one empty message, so the operation is always called with exactly one, an operation \
                  that takes several messages too. Typed at a terminal, the input ends with Ctrl-D (on Windows, Ctrl-Z and then \
                  Enter). A message may hold at most 4 MiB less 64 bytes: vx refuses more before it sends anything.\n\n\
                  Each message of the answer is written to standard output as its bytes, one after the other; with \
                  --json, each is a line of its own."
)]
pub struct Call {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "the guest service", add = completion::thing(Thing::GuestService))]
    pub service: String,
    #[arg(help = "the operation, as the service names it")]
    pub method: String,
}

fn said(bytes: Vec<u8>) -> api::CallRequest {
    api::CallRequest {
        request: Some(api::call_request::Request::Chunk(api::Chunk {
            bytes,
            ended: false,
            cut: false,
        })),
    }
}

impl Call {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let start = api::CallRequest {
            request: Some(api::call_request::Request::Start(api::CallStart {
                machine: self.machine,
                service: self.service,
                method: self.method,
            })),
        };
        let mut interrupt = Interrupt::listen()?;
        // A thread of its own, which vx does not wait for when it is interrupted while a terminal is still being read.
        // Read no further than one byte past what a call's message may hold: more is refused before any of it is sent.
        let (read, whole) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let mut whole = Vec::new();
            let most = u64::try_from(LARGEST_CALL_INPUT)
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            let _ = read.send(
                std::io::stdin()
                    .take(most)
                    .read_to_end(&mut whole)
                    .map(|_| whole),
            );
        });
        let message = tokio::select! {
            read = whole => read
                .map_err(|_| Failure::unavailable("standard input could not be read"))?
                .map_err(|error| Failure::unavailable(format!("standard input could not be read whole: {error}")))?,
            _ = interrupt.recv() => return Ok(INTERRUPTED),
        };
        if message.len() > LARGEST_CALL_INPUT {
            return Err(Failure::invalid(format!(
                "standard input is more than {LARGEST_CALL_INPUT} bytes (4 MiB less 64), the most one call's message may hold: nothing was sent"
            ))
            .detail("most", LARGEST_CALL_INPUT));
        }
        let (sender, receiver) = mpsc::channel(2);
        sender.send(start).await.map_err(|_| lost())?;
        sender.send(said(message)).await.map_err(|_| lost())?;
        drop(sender);
        let called = async {
            Ok(cx
                .control()
                .await?
                .inside
                .call(ReceiverStream::new(receiver))
                .await?
                .into_inner())
        };
        let Some(mut answers) = interrupt.before(called).await? else {
            return Ok(INTERRUPTED);
        };
        let mut output = Passed::to(Side::Stdout, Terminal::Kept);
        loop {
            tokio::select! {
                answer = answers.message() => match answer? {
                    Some(chunk) if cx.out.json => cx.out.item(json::of(&chunk, "virtax.control.inside.Chunk"), View::Nothing),
                    Some(chunk) => output.write(&chunk.bytes),
                    None => return Ok(0),
                },
                _ = interrupt.recv() => return Ok(INTERRUPTED),
            }
        }
    }
}

#[derive(Args)]
pub struct Env {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[command(flatten)]
    pub inner: Inner,
}

pub fn environment_text(machine: &virtax::Machine) -> View {
    let environment = machine
        .inside
        .as_ref()
        .map(|inside| inside.environment.clone())
        .unwrap_or_default();
    View::Text(format!(
        "The machine {} has {} variables, {} stores of variables and {} secret files.",
        machine.id,
        environment.env.len(),
        environment.env_from.len(),
        environment.files.len()
    ))
}

impl Env {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let environment = making::environment(&self.inner)?;
        let machine = cx
            .client()
            .await?
            .machine(self.machine)
            .set_environment(environment)
            .await?;
        cx.out
            .answer(crate::machine::answer(&machine), environment_text(&machine));
        Ok(0)
    }
}

#[derive(Args)]
pub struct GuestServices {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "each guest service it has; with none, it has none", add = completion::thing(Thing::GuestService))]
    pub names: Vec<String>,
    #[command(flatten)]
    pub services: Services,
}

pub fn services_text(machine: &virtax::Machine) -> View {
    let names: Vec<&str> = machine
        .inside
        .as_ref()
        .map(|inside| inside.services.as_slice())
        .unwrap_or_default()
        .iter()
        .map(|used| used.service.as_str())
        .collect();
    let has = if names.is_empty() {
        "no guest services".to_owned()
    } else {
        format!("the guest services {}", names.join(", "))
    };
    View::Text(format!("The machine {} has {has}.", machine.id))
}

impl GuestServices {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let services = making::services(&self.names, &self.services)?;
        let machine = cx
            .client()
            .await?
            .machine(self.machine)
            .set_services(services)
            .await?;
        cx.out
            .answer(crate::machine::answer(&machine), services_text(&machine));
        Ok(0)
    }
}

#[cfg(test)]
mod signal_tests {
    use super::signalled;

    #[test]
    fn a_signal_is_numbered_as_linux_numbers_it_whatever_vx_runs_on() {
        for (name, code) in [
            ("TERM", 143),
            ("SIGKILL", 137),
            ("int", 130),
            ("USR1", 138),
            ("SIGUSR2", 140),
            ("BUS", 135),
            ("CHLD", 145),
            ("STOP", 147),
            ("PWR", 158),
            ("SYS", 159),
            ("IOT", 134),
            ("9", 137),
            ("NOSUCH", 128),
        ] {
            assert_eq!(signalled(name), code, "{name}");
        }
    }
}
