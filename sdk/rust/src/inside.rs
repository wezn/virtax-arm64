//! Reaching inside an oci machine: running a command, a tunnel to a port or a socket, its command's logs, and a call
//! to one of its guest services. Each goes to init in the machine through its worker; nothing of it is kept in the
//! cluster.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use tokio_stream::{Stream, StreamExt};
use virtax_client::api::inside as api;

use crate::Error;
use crate::client::Client;
use crate::ids::MachineId;
use crate::machine::Ended;
use crate::wire::{self, Carried};
use crate::words::words;

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Error>> + Send>>;

struct Through<S, F> {
    stream: Option<S>,
    last: F,
}

fn through<S, F>(stream: S, last: F) -> Through<S, F>
where
    S: Stream + Unpin,
    F: FnMut(&S::Item) -> bool + Unpin,
{
    Through {
        stream: Some(stream),
        last,
    }
}

impl<S, F> Stream for Through<S, F>
where
    S: Stream + Unpin,
    F: FnMut(&S::Item) -> bool + Unpin,
{
    type Item = S::Item;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<S::Item>> {
        use std::task::Poll;
        let Some(stream) = self.stream.as_mut() else {
            return Poll::Ready(None);
        };
        match Pin::new(stream).poll_next(context) {
            Poll::Ready(Some(item)) => {
                if (self.last)(&item) {
                    self.stream = None;
                }
                Poll::Ready(Some(item))
            }
            Poll::Ready(None) => {
                self.stream = None;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// What is typed, its bytes in pieces of at most a piece.
fn typed_pieces(typed: Typed) -> TypedPieces {
    match typed {
        Typed::Chunk(bytes) => TypedPieces::Bytes(crate::pieces::cut(bytes)),
        other => TypedPieces::One(Some(other)),
    }
}

/// The pieces of one thing typed: its bytes cut, or the thing itself.
enum TypedPieces {
    Bytes(crate::pieces::Cut),
    One(Option<Typed>),
}

impl Iterator for TypedPieces {
    type Item = Typed;

    fn next(&mut self) -> Option<Typed> {
        match self {
            Self::Bytes(cut) => cut.next().map(Typed::Chunk),
            Self::One(one) => one.take(),
        }
    }
}

fn last_typed(typed: &Typed) -> bool {
    matches!(typed, Typed::End)
}

fn last_written(written: &Result<Written, Error>) -> bool {
    matches!(written, Ok(Written::Exited(_) | Written::Taken))
}

words! {
    /// A signal a caller can send a command it runs.
    Signal, "signal" {
        /// SIGINT, as Ctrl-C sends it.
        Int => "int",
        /// SIGTERM.
        Term => "term",
        /// SIGKILL.
        Kill => "kill",
        /// SIGHUP.
        Hup => "hup",
    }
}

words! {
    /// Which of a command's streams a line of its logs was written to.
    LineStream, "line stream" {
        /// What it wrote as output.
        Output => "output",
        /// What it wrote as errors.
        Errors => "errors",
    }
}

/// A terminal's size, in characters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Terminal {
    /// How many columns.
    pub columns: u32,
    /// How many rows.
    pub rows: u32,
}

impl Terminal {
    /// A terminal this many columns wide and rows high.
    #[must_use]
    pub const fn new(columns: u32, rows: u32) -> Self {
        Self { columns, rows }
    }
}

/// A command to run inside a machine: [`MachineHandle::exec`](crate::MachineHandle::exec).
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub struct Exec {
    command: Vec<String>,
    cwd: Option<String>,
    env: BTreeMap<String, String>,
    user: Option<String>,
    terminal: Option<Terminal>,
    timeout: Option<Duration>,
    name: Option<String>,
    keep: Option<bool>,
}

impl Exec {
    /// This command, its program first.
    pub fn new<S: Into<String>>(command: impl IntoIterator<Item = S>) -> Self {
        Self {
            command: command.into_iter().map(Into::into).collect(),
            cwd: None,
            env: BTreeMap::new(),
            user: None,
            terminal: None,
            timeout: None,
            name: None,
            keep: None,
        }
    }

    /// Gives it a name by which it is joined again once the call that started it has broken, as it does when the
    /// machine moves; it means something only with [`Exec::keep`].
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Leaves it running when whoever asked for it goes away. Unless said, a command whose caller is gone is asked
    /// to end, and ended three seconds later if it still runs.
    pub fn keep(mut self) -> Self {
        self.keep = Some(true);
        self
    }

    /// Runs it in this directory.
    pub fn cwd(mut self, cwd: impl Into<String>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    /// Sets this variable for it, over the machine's own.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(name.into(), value.into());
        self
    }

    /// Runs it as this user: a name or a number, and after a colon a group.
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.user = Some(user.into());
        self
    }

    /// Gives it a terminal of this size; what it writes as errors then comes with its output.
    pub fn terminal(mut self, terminal: Terminal) -> Self {
        self.terminal = Some(terminal);
        self
    }

    /// Kills it when it has not ended by then, a span of whole seconds.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    fn wire(self) -> Result<api::Exec, Error> {
        Ok(api::Exec {
            command: self.command,
            cwd: self.cwd,
            env: self.env.into_iter().collect(),
            user: self.user,
            terminal: self.terminal.map(|terminal| api::Terminal {
                columns: terminal.columns,
                rows: terminal.rows,
            }),
            timeout: self
                .timeout
                .map(|timeout| wire::as_given("timeout", Carried::Seconds(timeout)))
                .transpose()?,
            r#as: self.name,
            keep: self.keep,
        })
    }
}

/// What a caller sends a command it runs.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Typed {
    /// Bytes for its input.
    Chunk(Vec<u8>),
    /// Its terminal's new size.
    Resize(Terminal),
    /// A signal.
    Signal(Signal),
    /// Nothing more will be typed.
    End,
}

impl Typed {
    fn wire(self) -> api::Typed {
        api::Typed {
            typed: Some(match self {
                Self::Chunk(bytes) => api::typed::Typed::Bytes(bytes),
                Self::Resize(terminal) => api::typed::Typed::Resize(api::Resize {
                    columns: terminal.columns,
                    rows: terminal.rows,
                }),
                Self::Signal(signal) => api::typed::Typed::Signal(
                    match signal {
                        Signal::Int => api::Signal::Int,
                        Signal::Term => api::Signal::Term,
                        Signal::Kill => api::Signal::Kill,
                        Signal::Hup => api::Signal::Hup,
                    }
                    .into(),
                ),
                Self::End => api::typed::Typed::End(true),
            }),
        }
    }
}

/// What a command writes, as it writes it, ending with how it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Written {
    /// Bytes of its output.
    Output(Vec<u8>),
    /// Bytes it wrote as errors.
    Errors(Vec<u8>),
    /// How it ended: the last thing said.
    Exited(Ended),
    /// Another caller joined the command, which runs on: the last thing said to the caller that had it.
    Taken,
    /// The first thing said to a join: how many bytes of what was typed the command has read, so that the caller
    /// types again from there and nothing typed is lost or given twice ([`KeptInput`] does it).
    Joined {
        /// The bytes of what was typed that the command has read.
        read: u64,
    },
    /// Said to a join right after [`Written::Joined`], only when what the caller had not yet had of what the command
    /// wrote is no longer all kept: so many bytes of it are gone, and what follows is not whole. They count in what
    /// the caller has had, the `had` of a [`MachineHandle::join_again`](crate::MachineHandle::join_again) after it:
    /// it goes on after them, and is not given them again.
    Missed(u64),
}

impl Written {
    fn from_wire(written: api::Written) -> Option<Self> {
        Some(match written.written? {
            api::written::Written::Output(bytes) => Self::Output(bytes),
            api::written::Written::Errors(bytes) => Self::Errors(bytes),
            api::written::Written::Exited(exited) => Self::Exited(match exited.exited? {
                api::exited::Exited::Code(code) => Ended::Code(code),
                api::exited::Exited::Signal(signal) => Ended::Signal(signal),
            }),
            api::written::Written::Taken(_) => Self::Taken,
            api::written::Written::Joined(joined) => Self::Joined { read: joined.read },
            api::written::Written::Missed(missed) => Self::Missed(missed),
        })
    }
}

/// What was typed into a kept command, the last 4 MiB of it, so that a join after its call broke types again what
/// the command had not read ([`MachineHandle::join_again`](crate::MachineHandle::join_again)). One keeper goes with
/// one command, from its exec on: everything typed into it passes through [`KeptInput::keep`].
#[derive(Clone, Default)]
pub struct KeptInput(std::sync::Arc<std::sync::Mutex<Kept>>);

#[derive(Default)]
struct Kept {
    bytes: std::collections::VecDeque<u8>,
    /// Where in all that was typed the bytes kept begin.
    from: u64,
    /// Whether the command's input was ended.
    ended: bool,
    /// Whether the command is known to have no terminal, so that an end it already has is let fall; unknown, an end
    /// is taken for a key, as on a terminal.
    pipe: bool,
}

impl KeptInput {
    /// The most of what was typed that is kept.
    pub const KEPT: usize = 4 << 20;

    /// A keeper with nothing typed yet, for a command that may have a terminal, where an end is a key that a shell
    /// takes for exit: a join after its call broke types the end of its input again only when the command had not
    /// read all that was typed, so that the end cannot have reached it. [`KeptInput::for_exec`] knows more.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A keeper with nothing typed yet, for the command `exec` starts: without a terminal, a join after its call
    /// broke types the end of its input again whenever it was typed, as one the command has already is let fall;
    /// with one, as [`KeptInput::new`].
    #[must_use]
    pub fn for_exec(exec: &Exec) -> Self {
        let keeper = Self::default();
        keeper.kept().pipe = exec.terminal.is_none();
        keeper
    }

    fn kept(&self) -> std::sync::MutexGuard<'_, Kept> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `typed`, its bytes kept as they go by.
    pub fn keep<S>(&self, typed: S) -> impl Stream<Item = Typed> + Send + 'static
    where
        S: Stream<Item = Typed> + Send + 'static,
    {
        let keeper = self.clone();
        typed.map(move |typed| {
            if matches!(typed, Typed::End) {
                keeper.kept().ended = true;
            }
            if let Typed::Chunk(bytes) = &typed {
                let mut kept = keeper.kept();
                kept.bytes.extend(bytes);
                let over = kept.bytes.len().max(Self::KEPT) - Self::KEPT;
                kept.bytes.drain(..over);
                kept.from += u64::try_from(over).unwrap_or(u64::MAX);
            }
            typed
        })
    }

    /// Whether a join that has `read` bytes of the command's input types its end again: when the end was typed, on
    /// its own input always; on a terminal only when the command had not read all that was typed.
    pub(crate) fn ends_again(&self, read: u64) -> bool {
        let kept = self.kept();
        let typed = kept.from + u64::try_from(kept.bytes.len()).unwrap_or(u64::MAX);
        kept.ended && (kept.pipe || read < typed)
    }

    /// What was typed from byte `read` on, of what is kept.
    pub(crate) fn from(&self, read: u64) -> Vec<u8> {
        let kept = self.kept();
        let skip = usize::try_from(read.max(kept.from) - kept.from).unwrap_or(usize::MAX);
        kept.bytes.iter().skip(skip).copied().collect()
    }
}

/// One line a machine's command wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Line {
    /// When it was written.
    pub at: Option<SystemTime>,
    /// Which of its streams it was written to.
    pub stream: LineStream,
    /// The line.
    pub line: String,
}

/// Where a tunnel goes inside a machine: [`MachineHandle::tunnel`](crate::MachineHandle::tunnel).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TunnelTo {
    /// A port, on this address inside the machine or on its loopback when none is given.
    Port {
        /// The port.
        port: u16,
        /// The address inside the machine.
        address: Option<String>,
    },
    /// A Unix socket, by its path inside the machine.
    Socket(String),
}

impl Client {
    pub(crate) async fn exec(
        &self,
        machine: MachineId,
        exec: Exec,
        typed: impl Stream<Item = Typed> + Send + 'static,
    ) -> Result<Answers<Written>, Error> {
        let start = api::ExecRequest {
            request: Some(api::exec_request::Request::Start(api::ExecStart {
                machine: machine.into(),
                exec: Some(exec.wire()?),
            })),
        };
        let typed = crate::pieces::pieces(through(Box::pin(typed), last_typed), typed_pieces).map(
            |typed| api::ExecRequest {
                request: Some(api::exec_request::Request::Typed(typed.wire())),
            },
        );
        let (typed, holding) = until_given_up(typed);
        let written = self
            .services
            .inside
            .clone()
            .exec(tokio_stream::once(start).chain(typed))
            .await?;
        Ok(held(
            Box::pin(through(
                Box::pin(written.into_inner().filter_map(|written| match written {
                    Ok(written) => Written::from_wire(written).map(Ok),
                    Err(status) => Some(Err(Error::from(status))),
                })),
                last_written,
            )),
            holding,
        ))
    }

    pub(crate) async fn join_exec(
        &self,
        machine: MachineId,
        name: String,
        had: Option<u64>,
        typed: impl Stream<Item = Typed> + Send + 'static,
    ) -> Result<Answers<Written>, Error> {
        let start = api::JoinRequest {
            request: Some(api::join_request::Request::Start(api::JoinStart {
                machine: machine.into(),
                exec: name,
                had,
            })),
        };
        let typed = crate::pieces::pieces(through(Box::pin(typed), last_typed), typed_pieces).map(
            |typed| api::JoinRequest {
                request: Some(api::join_request::Request::Typed(typed.wire())),
            },
        );
        let (typed, holding) = until_given_up(typed);
        let written = self
            .services
            .inside
            .clone()
            .join(tokio_stream::once(start).chain(typed))
            .await?;
        Ok(held(
            Box::pin(through(
                Box::pin(written.into_inner().filter_map(|written| match written {
                    Ok(written) => Written::from_wire(written).map(Ok),
                    Err(status) => Some(Err(Error::from(status))),
                })),
                last_written,
            )),
            holding,
        ))
    }

    pub(crate) async fn tunnel(
        &self,
        machine: MachineId,
        to: TunnelTo,
        sent: impl Stream<Item = Vec<u8>> + Send + 'static,
    ) -> Result<Answers<Vec<u8>>, Error> {
        let start = api::TunnelRequest {
            request: Some(api::tunnel_request::Request::Start(api::TunnelStart {
                machine: machine.into(),
                to: Some(match to {
                    TunnelTo::Port { port, address } => api::tunnel_start::To::Port(api::Port {
                        port: u32::from(port),
                        address,
                    }),
                    TunnelTo::Socket(socket) => api::tunnel_start::To::Socket(socket),
                }),
                halves: Some(true),
            })),
        };
        let sent = crate::pieces::pieces(Box::pin(sent), crate::pieces::cut)
            .map(|bytes| api::Chunk {
                bytes,
                ended: false,
                cut: false,
            })
            .chain(tokio_stream::once(api::Chunk {
                bytes: Vec::new(),
                ended: true,
                cut: false,
            }))
            .map(|piece| api::TunnelRequest {
                request: Some(api::tunnel_request::Request::Chunk(piece)),
            });
        // An answer dropped before its end cuts the tunnel: the machine's end
        // is reset, never told an end (a unix socket, which has no reset, is
        // closed), and nothing more is sent after.
        let (cuts, mut cut) = tokio::sync::oneshot::channel::<()>();
        let (send, said) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            let mut sent = std::pin::pin!(sent);
            loop {
                let piece = tokio::select! {
                    biased;
                    dropped = &mut cut, if !cut.is_terminated() => match dropped {
                        Ok(()) => {
                            let _ = send.send(cut_piece()).await;
                            return;
                        }
                        Err(_) => continue,
                    },
                    piece = sent.next() => piece,
                };
                let Some(piece) = piece else { return };
                if send.send(piece).await.is_err() {
                    return;
                }
            }
        });
        let back = self
            .services
            .inside
            .clone()
            .tunnel(
                tokio_stream::once(start).chain(tokio_stream::wrappers::ReceiverStream::new(said)),
            )
            .await?;
        Ok(halves(back.into_inner(), cuts))
    }

    pub(crate) async fn logs(
        &self,
        machine: MachineId,
        follow: bool,
        tail: Option<u32>,
    ) -> Result<Answers<Line>, Error> {
        let request = api::LogsRequest {
            machine: machine.into(),
            follow: Some(follow),
            tail,
        };
        let lines = self.services.inside.clone().logs(request).await?;
        Ok(Box::pin(lines.into_inner().map(|line| {
            line.map(|line| Line {
                at: wire::time(line.at.as_ref()),
                stream: match line.stream() {
                    api::line::Stream::Output => LineStream::Output,
                    api::line::Stream::Errors => LineStream::Errors,
                },
                line: line.line,
            })
            .map_err(Error::from)
        })))
    }

    pub(crate) async fn call(
        &self,
        machine: MachineId,
        service: String,
        method: String,
        said: impl Stream<Item = Vec<u8>> + Send + 'static,
    ) -> Result<Answers<Vec<u8>>, Error> {
        let start = api::CallRequest {
            request: Some(api::call_request::Request::Start(api::CallStart {
                machine: machine.into(),
                service,
                method,
            })),
        };
        let said = said.map(|bytes| api::CallRequest {
            request: Some(api::call_request::Request::Chunk(api::Chunk {
                bytes,
                ended: false,
                cut: false,
            })),
        });
        let (said, holding) = until_given_up(said);
        let back = self
            .services
            .inside
            .clone()
            .call(tokio_stream::once(start).chain(said))
            .await?;
        Ok(held(
            Box::pin(
                back.into_inner()
                    .map(|chunk| chunk.map(|chunk| chunk.bytes).map_err(Error::from)),
            ),
            holding,
        ))
    }
}

/// What a tunnel with halves gives back: its bytes, ending where the far end ends what it sends (ended) or, from a
/// control or an init that has no halves, where the call ends. The call itself is held on after the far end's end,
/// so that what the caller still sends reaches it, until the caller ends its own; before that end, dropping the
/// answers ends the tunnel as before.
/// How long a tunnel given up before its end is held for its cut to be
/// heard: a machine's end that knows cuts fails it at once.
const CUT_HEARD: std::time::Duration = std::time::Duration::from_secs(5);

/// What a tunnel says when its answer is dropped before its end.
fn cut_piece() -> api::TunnelRequest {
    api::TunnelRequest {
        request: Some(api::tunnel_request::Request::Chunk(api::Chunk {
            bytes: Vec::new(),
            ended: false,
            cut: true,
        })),
    }
}

/// A tunnel whose answer was given up before its end: the cut is said while
/// the answer is still held, since what is sent after it is let go never
/// arrives, and the answer is read on until the machine's end has failed it,
/// for a while at most.
async fn given_up(cuts: tokio::sync::oneshot::Sender<()>, mut back: tonic::Streaming<api::Chunk>) {
    let _ = cuts.send(());
    let _ = tokio::time::timeout(CUT_HEARD, async {
        while let Ok(Some(_)) = back.message().await {}
    })
    .await;
}

fn halves(
    mut back: tonic::Streaming<api::Chunk>,
    cuts: tokio::sync::oneshot::Sender<()>,
) -> Answers<Vec<u8>> {
    let (send, receive) = tokio::sync::mpsc::channel(16);
    tokio::spawn(async move {
        loop {
            let piece = tokio::select! {
                piece = back.message() => piece,
                () = send.closed() => return given_up(cuts, back).await,
            };
            match piece {
                Ok(Some(piece)) if piece.ended => break,
                // Given up while a piece waited to be taken: a cut as well.
                Ok(Some(piece)) => {
                    if send.send(Ok(piece.bytes)).await.is_err() {
                        return given_up(cuts, back).await;
                    }
                }
                Ok(None) => return,
                Err(status) => {
                    let _ = send.send(Err(Error::from(status))).await;
                    return;
                }
            }
        }
        drop(send);
        while let Ok(Some(_)) = back.message().await {}
    });
    Box::pin(tokio_stream::wrappers::ReceiverStream::new(receive))
}

/// What a call that is answered as it is sent sends, ending once the answers it belongs to are dropped. A caller gives
/// such a call up by dropping its answers, and the call then ends at the other end too, whatever input the caller
/// still holds open: HTTP/2 holds a call open while what it sends has not ended.
pub(crate) struct UntilGivenUp<S> {
    input: std::pin::Pin<Box<S>>,
    given_up: tokio::sync::oneshot::Receiver<()>,
    ended: bool,
}

impl<S: Stream> Stream for UntilGivenUp<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<S::Item>> {
        use std::future::Future as _;
        if self.ended {
            return std::task::Poll::Ready(None);
        }
        if std::pin::Pin::new(&mut self.given_up).poll(cx).is_ready() {
            self.ended = true;
            return std::task::Poll::Ready(None);
        }
        self.input.as_mut().poll_next(cx)
    }
}

/// INPUT, ending once what [`held`] is given is dropped.
pub(crate) fn until_given_up<S: Stream>(
    input: S,
) -> (UntilGivenUp<S>, tokio::sync::oneshot::Sender<()>) {
    let (holding, given_up) = tokio::sync::oneshot::channel();
    (
        UntilGivenUp {
            input: Box::pin(input),
            given_up,
            ended: false,
        },
        holding,
    )
}

/// ANSWERS, holding what ends the call's input until they are dropped.
pub(crate) fn held<T: Send + 'static>(
    answers: Answers<T>,
    holding: tokio::sync::oneshot::Sender<()>,
) -> Answers<T> {
    Box::pin(answers.map(move |answer| {
        let _ = &holding;
        answer
    }))
}
