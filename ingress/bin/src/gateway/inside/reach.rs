use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::service::Interceptor;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status, Streaming};
use virtax_cluster::ports;
use virtax_cluster::proof::NodeProof;
use virtax_init_proto::files as wire_files;
use virtax_init_proto::init as wire;
use virtax_machine::MachineId;

use super::{
    AcceptFailed, Arrived, Connection, ConnectionId, Contents, Entry, EntryType, Exec, ExecFailed,
    Exited, FileFailed, FilePath, Forgot, JoinFailed, ListenFailed, Place, Signal, TunnelFailed,
    Typed, Unreachable, Written,
};
use crate::state::Learned;

pub mod proto {
    tonic::include_proto!("virtax.worker");
}

use proto::reach_client::ReachClient;
use proto::{CallRequest, CallStart, Chunk, call_request};

const SAID_WAITING: usize = 64;
const PIPE: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
enum Method {
    Exec,
    Join,
    Forget,
    Tunnel,
    Listen,
    Accept,
    Read,
    Write,
    Stat,
    List,
    Mkdir,
    Set,
    Remove,
    Rename,
    Realpath,
    Open,
    Browse,
}

impl Method {
    fn path(self) -> &'static str {
        match self {
            Self::Exec => "/virtax.init.Init/Exec",
            Self::Join => "/virtax.init.Init/Join",
            Self::Forget => "/virtax.init.Init/Forget",
            Self::Tunnel => "/virtax.init.Init/Tunnel",
            Self::Listen => "/virtax.init.Init/Listen",
            Self::Accept => "/virtax.init.Init/Accept",
            Self::Read => "/virtax.files.Files/Read",
            Self::Write => "/virtax.files.Files/Write",
            Self::Stat => "/virtax.files.Files/Stat",
            Self::List => "/virtax.files.Files/List",
            Self::Mkdir => "/virtax.files.Files/Mkdir",
            Self::Set => "/virtax.files.Files/Set",
            Self::Remove => "/virtax.files.Files/Remove",
            Self::Rename => "/virtax.files.Files/Rename",
            Self::Realpath => "/virtax.files.Files/Realpath",
            Self::Open => "/virtax.files.Files/Open",
            Self::Browse => "/virtax.files.Files/Browse",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Reach {
    learned: Learned,
    proof: NodeProof,
    machine: MachineId,
    /// Whether the machine's init may know forget: until it says it does not,
    /// once.
    forgets: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

fn unreachable(status: &Status) -> Unreachable {
    Unreachable(status.message().to_owned())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    NoSuchMachine,
    WrongPhase,
    NoSuchOperation,
    NobodyInside,
}

impl Refusal {
    fn of(status: &Status) -> Option<Self> {
        match (status.code(), status.message()) {
            (Code::NotFound, "no such machine") => Some(Self::NoSuchMachine),
            (Code::FailedPrecondition, "the machine cannot do this in the phase it is in") => {
                Some(Self::WrongPhase)
            }
            (Code::InvalidArgument, "the method is not the path of an operation") => {
                Some(Self::NoSuchOperation)
            }
            (Code::Unavailable, "nothing inside the machine answers") => Some(Self::NobodyInside),
            _ => None,
        }
    }

    fn line(self) -> &'static str {
        match self {
            Self::NoSuchMachine => "the machine is not on the worker it should be on; try again",
            Self::WrongPhase => "the machine cannot do this in the phase it is in",
            Self::NoSuchOperation => "the machine's init does not know this operation",
            Self::NobodyInside => "nothing inside the machine answers",
        }
    }
}

fn refused(status: Status) -> Status {
    match Refusal::of(&status) {
        Some(refusal) => Status::aborted(refusal.line()),
        None => status,
    }
}

/// What init is told first of a command: everything but what is typed.
fn first_request(exec: Exec) -> wire::ExecRequest {
    wire::ExecRequest {
        command: exec.command,
        cwd: exec.cwd,
        env: exec.env.into_iter().collect(),
        user: exec.user,
        terminal: exec.terminal.map(|size| wire::Terminal {
            columns: size.columns,
            rows: size.rows,
        }),
        timeout: exec.timeout.map(|timeout| timeout.as_secs_f64()),
        typed: None,
        keep: exec.keep.then_some(true),
        name: exec.name,
    }
}

fn wire_typed(said: Typed) -> wire::Typed {
    let typed = match said {
        Typed::Chunk(bytes) => wire::typed::Typed::Chunk(wire::Chunk {
            bytes: bytes.to_vec(),
            ended: false,
            cut: false,
        }),
        Typed::Resize(size) => wire::typed::Typed::Resize(wire::Resize {
            columns: size.columns,
            rows: size.rows,
        }),
        Typed::Signal(signal) => wire::typed::Typed::Signal(match signal {
            Signal::Int => wire::Signal::Int,
            Signal::Term => wire::Signal::Term,
            Signal::Kill => wire::Signal::Kill,
            Signal::Hup => wire::Signal::Hup,
        } as i32),
        Typed::End => wire::typed::Typed::End(true),
    };
    wire::Typed { typed: Some(typed) }
}

/// What a command of `machine`, called on the worker `worker`, writes, as
/// init says it, until it ends or is taken; a call that breaks before either
/// ends with the worker unavailable, so that the command can be joined
/// again, and how it broke goes to the log.
fn relayed(
    mut answers: Streaming<Chunk>,
    machine: MachineId,
    worker: String,
) -> mpsc::Receiver<Written> {
    let (written, out) = mpsc::channel(SAID_WAITING);
    tokio::spawn(async move {
        loop {
            let chunk = match answers.message().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => {
                    tracing::warn!(%machine, %worker, "the worker ended a command's call before the command ended");
                    let _ = written.send(Written::Unavailable).await;
                    return;
                }
                Err(status) => {
                    let status = virtax_program::unavailable_when_gone(status);
                    tracing::warn!(%machine, %worker, why = status.message(), "a command's call to its worker broke");
                    let _ = written.send(Written::Unavailable).await;
                    return;
                }
            };
            let Ok(said) = wire::Written::decode(chunk.bytes.as_slice()) else {
                continue;
            };
            let said = match said.written {
                Some(wire::written::Written::Output(bytes)) => Written::Output(bytes.into()),
                Some(wire::written::Written::Errors(bytes)) => Written::Errors(bytes.into()),
                Some(wire::written::Written::Exited(exited)) => {
                    Written::Exited(match exited.exited {
                        Some(wire::exited::Exited::Code(code)) => Exited::Code(code),
                        Some(wire::exited::Exited::Signal(signal)) => Exited::Signal(signal),
                        None => Exited::Code(-1),
                    })
                }
                Some(wire::written::Written::Taken(_)) => Written::Taken,
                Some(wire::written::Written::Joined(joined)) => Written::Joined(joined.read),
                Some(wire::written::Written::Missed(missed)) => Written::Missed(missed),
                None => continue,
            };
            let last = matches!(said, Written::Exited(_) | Written::Taken);
            if written.send(said).await.is_err() || last {
                return;
            }
        }
    });
    out
}

/// A connection to the worker at `at`, made within
/// [`virtax_program::NODE_CONNECT`] and pinged all along: a request into a
/// machine whose worker is gone without a word fails within seconds,
/// whatever it waits for.
async fn worker_channel(at: String) -> Result<Channel, Status> {
    let endpoint = Endpoint::from_shared(at).map_err(|error| {
        Status::aborted(format!("the machine's worker cannot be reached: {error}"))
    })?;
    virtax_program::node_endpoint(endpoint)
        .connect()
        .await
        .map_err(|error| {
            Status::aborted(format!("the machine's worker cannot be reached: {error}"))
        })
}

impl Reach {
    pub fn new(learned: Learned, proof: NodeProof, machine: MachineId) -> Self {
        Self {
            learned,
            proof,
            machine,
            forgets: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
        }
    }

    fn worker(&self) -> Result<String, Unreachable> {
        let view = self.learned.borrow();
        let machine = view
            .machine(&self.machine)
            .ok_or_else(|| Unreachable(format!("the cluster has no machine {}", self.machine)))?;
        let on = machine
            .on
            .as_ref()
            .ok_or_else(|| Unreachable(format!("the machine {} is on no worker", self.machine)))?;
        let worker = view
            .worker(on)
            .ok_or_else(|| Unreachable(format!("the cluster has no worker {on}")))?;
        Ok(match worker.at.as_str().parse::<IpAddr>() {
            Ok(address) => format!("http://{}", SocketAddr::new(address, ports::WORKERS)),
            Err(_) => format!("http://{}:{}", worker.at, ports::WORKERS),
        })
    }

    async fn call(
        &self,
        method: Method,
        said: mpsc::Receiver<Bytes>,
    ) -> Result<Streaming<Chunk>, Status> {
        Ok(self.called(method, said).await?.0)
    }

    /// A call into the machine, with the worker it was made to.
    async fn called(
        &self,
        method: Method,
        said: mpsc::Receiver<Bytes>,
    ) -> Result<(Streaming<Chunk>, String), Status> {
        let at = self
            .worker()
            .map_err(|Unreachable(reason)| Status::unavailable(reason))?;
        let channel = worker_channel(at.clone()).await?;
        let mut client = ReachClient::new(channel);
        let start = CallRequest {
            request: Some(call_request::Request::Start(CallStart {
                machine: self.machine.to_string(),
                method: method.path().to_owned(),
            })),
        };
        let chunks = ReceiverStream::new(said).map(|bytes| CallRequest {
            request: Some(call_request::Request::Chunk(Chunk {
                bytes: bytes.to_vec(),
            })),
        });
        let requests = tokio_stream::once(start).chain(chunks);
        let proof = self.proof.carry().call(Request::new(()))?;
        let mut request = Request::new(requests);
        *request.metadata_mut() = proof.into_parts().0;
        Ok((
            client.call(request).await.map_err(refused)?.into_inner(),
            at,
        ))
    }

    async fn once<A: Message + Default>(
        &self,
        method: Method,
        request: impl Message,
    ) -> Result<A, Status> {
        let (send, said) = mpsc::channel(1);
        let _ = send.send(Bytes::from(request.encode_to_vec())).await;
        drop(send);
        let mut answers = self.call(method, said).await?;
        let chunk = answers
            .message()
            .await
            .map_err(virtax_program::unavailable_when_gone)?
            .ok_or_else(|| Status::unavailable("init said nothing"))?;
        A::decode(chunk.bytes.as_slice()).map_err(|error| Status::unavailable(error.to_string()))
    }

    pub async fn exec(
        &self,
        exec: Exec,
        mut typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, ExecFailed> {
        let (send, said) = mpsc::channel(SAID_WAITING);
        let user = exec.user.clone();
        let first = first_request(exec);
        let _ = send.send(Bytes::from(first.encode_to_vec())).await;
        tokio::spawn(async move {
            while let Some(said) = typed.recv().await {
                let request = wire::ExecRequest {
                    typed: Some(wire_typed(said)),
                    ..wire::ExecRequest::default()
                };
                if send
                    .send(Bytes::from(request.encode_to_vec()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        let answers =
            self.called(Method::Exec, said)
                .await
                .map_err(|status| match status.code() {
                    Code::InvalidArgument => ExecFailed::NoSuchUser(user.unwrap_or_default()),
                    _ => ExecFailed::Unreachable(unreachable(&status)),
                })?;
        Ok(relayed(answers.0, self.machine.clone(), answers.1))
    }

    /// Takes up again the kept command of this name where the machine is
    /// now: what it wrote while nobody had it, then what it writes.
    pub async fn join(
        &self,
        name: &str,
        had: u64,
        mut typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, JoinFailed> {
        let (send, said) = mpsc::channel(SAID_WAITING);
        let first = wire::JoinRequest {
            exec: name.to_owned(),
            typed: None,
            had: Some(had),
        };
        let _ = send.send(Bytes::from(first.encode_to_vec())).await;
        tokio::spawn(async move {
            while let Some(said) = typed.recv().await {
                let request = wire::JoinRequest {
                    exec: String::new(),
                    typed: Some(wire_typed(said)),
                    had: None,
                };
                if send
                    .send(Bytes::from(request.encode_to_vec()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        let answers =
            self.called(Method::Join, said)
                .await
                .map_err(|status| match status.code() {
                    Code::NotFound => JoinFailed::NoSuchExec(name.to_owned()),
                    Code::Unimplemented => JoinFailed::Unknown,
                    _ => JoinFailed::Unreachable(unreachable(&status)),
                })?;
        Ok(relayed(answers.0, self.machine.clone(), answers.1))
    }

    /// Tells init its caller has had the end of the kept command `name`. An
    /// init from before forget is asked it once: then the gateway takes it
    /// as nothing to do, and asks it no more.
    pub async fn forget(&self, name: &str) -> Forgot {
        use std::sync::atomic::Ordering;
        if !self.forgets.load(Ordering::Relaxed) {
            return Forgot::Unknown;
        }
        let request = wire::ForgetRequest {
            exec: name.to_owned(),
        };
        match self
            .once::<wire::ForgetAnswer>(Method::Forget, request)
            .await
        {
            Ok(wire::ForgetAnswer { forgotten: true }) => Forgot::Forgotten,
            Ok(wire::ForgetAnswer { forgotten: false }) => Forgot::Runs,
            Err(status) => match status.code() {
                Code::NotFound => Forgot::NoSuchExec,
                Code::Unimplemented => {
                    if self.forgets.swap(false, Ordering::Relaxed) {
                        tracing::debug!(machine = %self.machine, "the machine's init does not know forget: what it keeps, it keeps its hour");
                    }
                    Forgot::Unknown
                }
                _ => Forgot::Unreachable(unreachable(&status)),
            },
        }
    }

    async fn piped<M: Message + 'static>(
        &self,
        method: Method,
        first: M,
        then: fn(Vec<u8>) -> M,
        ended: Option<M>,
    ) -> Result<Connection, Status> {
        let (send, said) = mpsc::channel(SAID_WAITING);
        let _ = send.send(Bytes::from(first.encode_to_vec())).await;
        let answers = self.call(method, said).await?;
        let (ours, theirs) = tokio::io::duplex(PIPE);
        let cut = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cutting = std::sync::Arc::clone(&cut);
        let (mut reading, writing) = tokio::io::split(ours);
        tokio::spawn(async move {
            let mut buffer = vec![0; PIPE];
            loop {
                match reading.read(&mut buffer).await {
                    Ok(0) => {
                        if let Some(ended) = ended {
                            let _ = send.send(Bytes::from(ended.encode_to_vec())).await;
                        }
                        return;
                    }
                    Err(_) => return,
                    Ok(read) => {
                        let sent = then(buffer.get(..read).unwrap_or_default().to_vec());
                        if send.send(Bytes::from(sent.encode_to_vec())).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        tokio::spawn(from_the_machine(answers, writing, cutting));
        Ok(Box::new(Cuttable { pipe: theirs, cut }))
    }

    pub async fn tunnel(
        &self,
        to: Place,
        user: Option<String>,
    ) -> Result<Connection, TunnelFailed> {
        let first = wire::TunnelRequest {
            to: Some(place(to)),
            sent: None,
            r#as: user,
            halves: Some(true),
        };
        let ended = wire::TunnelRequest {
            to: None,
            sent: Some(wire::Chunk {
                bytes: Vec::new(),
                ended: true,
                cut: false,
            }),
            r#as: None,
            halves: None,
        };
        self.piped(
            Method::Tunnel,
            first,
            |bytes| wire::TunnelRequest {
                to: None,
                sent: Some(wire::Chunk {
                    bytes,
                    ended: false,
                    cut: false,
                }),
                r#as: None,
                halves: None,
            },
            Some(ended),
        )
        .await
        .map_err(|status| match (status.code(), no_such_user(&status)) {
            (Code::NotFound, _) => TunnelFailed::NothingListens,
            (_, Some(user)) => TunnelFailed::NoSuchUser(user),
            _ => TunnelFailed::Unreachable(unreachable(&status)),
        })
    }

    pub async fn listen(
        &self,
        at: Place,
        user: Option<String>,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        self.listening(wire::ListenRequest {
            at: Some(place(at)),
            r#for: None,
            r#as: user,
        })
        .await
    }

    pub async fn listen_for(
        &self,
        path: String,
        user: String,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        self.listening(wire::ListenRequest {
            at: Some(place(Place::Socket(path))),
            r#for: Some(user),
            r#as: None,
        })
        .await
    }

    async fn listening(
        &self,
        request: wire::ListenRequest,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        let (send, said) = mpsc::channel(1);
        let _ = send.send(Bytes::from(request.encode_to_vec())).await;
        let mut answers = self.call(Method::Listen, said).await.map_err(|status| {
            match (status.code(), no_such_user(&status)) {
                (Code::FailedPrecondition, _) => ListenFailed::InUse,
                (Code::PermissionDenied, _) => ListenFailed::NotAllowed(
                    virtax_program::failure_detail::<wire::NotAllowed>(
                        &status,
                        "virtax.init.NotAllowed",
                    )
                    .map_or_else(|| status.message().to_owned(), |not| not.user),
                ),
                (_, Some(user)) => ListenFailed::NoSuchUser(user),
                _ => ListenFailed::Unreachable(unreachable(&status)),
            }
        })?;
        let (arrived, out) = mpsc::channel(SAID_WAITING);
        tokio::spawn(async move {
            let _open = send;
            loop {
                let answer = tokio::select! {
                    () = arrived.closed() => return,
                    answer = answers.message() => answer,
                };
                // A listen that stops takes no more connections and says
                // nothing into anyone's stream; the log says why.
                let chunk = match answer {
                    Ok(Some(chunk)) => chunk,
                    Ok(None) => {
                        tracing::info!(
                            "a forwarded listen in the machine ended there; it takes no more connections"
                        );
                        return;
                    }
                    Err(status) => {
                        tracing::warn!(%status, "a forwarded listen's call broke; it takes no more connections");
                        return;
                    }
                };
                let Ok(said) = wire::ListenAnswer::decode(chunk.bytes.as_slice()) else {
                    continue;
                };
                let said = Arrived {
                    connection: ConnectionId(said.connection),
                    from: said.from,
                };
                if arrived.send(said).await.is_err() {
                    return;
                }
            }
        });
        Ok(out)
    }

    pub async fn accept(&self, connection: ConnectionId) -> Result<Connection, AcceptFailed> {
        let first = wire::AcceptRequest {
            connection: connection.0.clone(),
            sent: None,
            halves: Some(true),
        };
        let ended = wire::AcceptRequest {
            connection: String::new(),
            sent: Some(wire::Chunk {
                bytes: Vec::new(),
                ended: true,
                cut: false,
            }),
            halves: None,
        };
        let id = connection.0.clone();
        self.piped(
            Method::Accept,
            first,
            |bytes| wire::AcceptRequest {
                connection: String::new(),
                sent: Some(wire::Chunk {
                    bytes,
                    ended: false,
                    cut: false,
                }),
                halves: None,
            },
            Some(ended),
        )
        .await
        .map_err(|status| match status.code() {
            Code::NotFound => AcceptFailed::NoSuchConnection(ConnectionId(id)),
            _ => AcceptFailed::Unreachable(unreachable(&status)),
        })
    }

    pub async fn read(
        &self,
        user: Option<&str>,
        path: FilePath,
        offset: Option<u64>,
        length: Option<u64>,
    ) -> Result<Contents, FileFailed> {
        let (send, said) = mpsc::channel(1);
        let request = wire_files::ReadRequest {
            path: path.clone(),
            offset,
            length,
            user: user.map(str::to_owned),
        };
        let _ = send.send(Bytes::from(request.encode_to_vec())).await;
        drop(send);
        let failed = |status: Status| file_failure(&path, user, &status);
        let mut answers = self.call(Method::Read, said).await.map_err(failed)?;
        let mut entry = None;
        let mut bytes = Vec::new();
        while let Some(chunk) = answers.message().await.map_err(failed)? {
            let said = wire_files::Read::decode(chunk.bytes.as_slice())
                .map_err(|error| FileFailed::Unreachable(error.to_string()))?;
            match said.read {
                Some(wire_files::read::Read::Entry(said)) => entry = Some(said),
                Some(wire_files::read::Read::Chunk(chunk)) => {
                    // No more is taken than was asked: what comes past it is
                    // refused before it is kept.
                    let arrived = (bytes.len() as u64).saturating_add(chunk.bytes.len() as u64);
                    if length.is_some_and(|asked| arrived > asked) {
                        return Err(more_than_asked());
                    }
                    bytes.extend_from_slice(&chunk.bytes);
                }
                Some(wire_files::read::Read::End(end)) => {
                    let arrived = bytes.len() as u64;
                    if end.sent != arrived {
                        return Err(FileFailed::SizeMismatch {
                            said: end.sent,
                            arrived,
                        });
                    }
                    let entry = entry
                        .ok_or_else(|| FileFailed::Unreachable("init sent no entry".to_owned()))?;
                    return Ok(Contents {
                        entry: from_wire(entry),
                        bytes: bytes.into(),
                    });
                }
                None => {}
            }
        }
        Err(FileFailed::Unreachable("the read was cut short".to_owned()))
    }

    /// The regular file at `path` opened once by init (`Open`), held for as
    /// long as the answer is: Unknown from an init of a build before it.
    pub async fn open(
        &self,
        user: Option<&str>,
        path: FilePath,
    ) -> Result<super::Opening, FileFailed> {
        let (ask, said) = mpsc::channel(4);
        let start = wire_files::OpenRequest {
            request: Some(wire_files::open_request::Request::Start(
                wire_files::OpenStart {
                    path: path.clone(),
                    user: user.map(str::to_owned),
                },
            )),
        };
        let _ = ask.send(Bytes::from(start.encode_to_vec())).await;
        // An init from before Open is read at the path, as before; one that
        // holds as many files as it may is refused, never read at the path,
        // which would not be one file.
        let refused = |status: Status| match status.code() {
            Code::Unimplemented => Ok(super::Opening::Unknown),
            Code::ResourceExhausted => Err(FileFailed::TooManyOpen),
            _ => Err(file_failure(&path, user, &status)),
        };
        let mut answers = match self.call(Method::Open, said).await {
            Ok(answers) => answers,
            Err(status) => return refused(status),
        };
        let first = match answers.message().await {
            Ok(Some(first)) => first,
            Ok(None) => return Err(FileFailed::Unreachable("the open was cut short".to_owned())),
            Err(status) => return refused(status),
        };
        let opened = wire_files::Opened::decode(first.bytes.as_slice())
            .map_err(|error| FileFailed::Unreachable(error.to_string()))?;
        let Some(wire_files::opened::Opened::Entry(entry)) = opened.opened else {
            return Err(FileFailed::Unreachable(
                "init opened the file without saying what it is".to_owned(),
            ));
        };
        Ok(super::Opening::Held(Box::new(super::Held {
            entry: from_wire(entry),
            holding: super::Holding::Reach(Box::new(Opened {
                ask,
                answers,
                path,
                user: user.map(str::to_owned),
            })),
        })))
    }

    /// The regular file at `path` read once from its start to its end: one
    /// Read, so that every byte is of the file that was there at its start.
    pub async fn stream(
        &self,
        user: Option<&str>,
        path: FilePath,
    ) -> Result<super::Streamed, FileFailed> {
        let (send, said) = mpsc::channel(1);
        let request = wire_files::ReadRequest {
            path: path.clone(),
            offset: None,
            length: None,
            user: user.map(str::to_owned),
        };
        let _ = send.send(Bytes::from(request.encode_to_vec())).await;
        drop(send);
        let user = user.map(str::to_owned);
        let failed =
            move |path: &FilePath, status: Status| file_failure(path, user.as_deref(), &status);
        let mut answers = self
            .call(Method::Read, said)
            .await
            .map_err(|status| failed(&path, status))?;
        let said = |chunk: Chunk| {
            wire_files::Read::decode(chunk.bytes.as_slice())
                .map_err(|error| FileFailed::Unreachable(error.to_string()))
        };
        let entry = match answers
            .message()
            .await
            .map_err(|status| failed(&path, status))?
        {
            Some(chunk) => match said(chunk)?.read {
                Some(wire_files::read::Read::Entry(entry)) => from_wire(entry),
                _ => return Err(FileFailed::Unreachable("init sent no entry".to_owned())),
            },
            None => return Err(FileFailed::Unreachable("the read was cut short".to_owned())),
        };
        let (bytes, arrive) = mpsc::channel(4);
        tokio::spawn(async move {
            let mut arrived = 0u64;
            loop {
                let next = match answers.message().await {
                    Ok(Some(chunk)) => said(chunk),
                    Ok(None) => Err(FileFailed::Unreachable("the read was cut short".to_owned())),
                    Err(status) => Err(failed(&path, status)),
                };
                let piece = match next.map(|read| read.read) {
                    Ok(Some(wire_files::read::Read::Chunk(chunk))) => {
                        arrived = arrived.saturating_add(chunk.bytes.len() as u64);
                        Ok(Bytes::from(chunk.bytes))
                    }
                    Ok(Some(wire_files::read::Read::End(end))) if end.sent == arrived => return,
                    Ok(Some(wire_files::read::Read::End(end))) => Err(FileFailed::SizeMismatch {
                        said: end.sent,
                        arrived,
                    }),
                    Ok(Some(wire_files::read::Read::Entry(_)) | None) => continue,
                    Err(failed) => Err(failed),
                };
                let failed = piece.is_err();
                if bytes.send(piece).await.is_err() || failed {
                    return;
                }
            }
        });
        Ok(super::Streamed {
            entry,
            bytes: arrive,
        })
    }

    pub async fn write(
        &self,
        user: Option<&str>,
        path: FilePath,
        mode: Option<u32>,
        size: Option<u64>,
        new: bool,
        mut bytes: mpsc::Receiver<Bytes>,
    ) -> Result<Entry, FileFailed> {
        let (send, said) = mpsc::channel(SAID_WAITING);
        let first = wire_files::WriteRequest {
            path: path.clone(),
            mode,
            size,
            bytes: None,
            user: user.map(str::to_owned),
            new: new.then_some(true),
        };
        let _ = send.send(Bytes::from(first.encode_to_vec())).await;
        tokio::spawn(async move {
            while let Some(chunk) = bytes.recv().await {
                let request = wire_files::WriteRequest {
                    bytes: Some(wire_files::Chunk {
                        bytes: chunk.to_vec(),
                    }),
                    ..wire_files::WriteRequest::default()
                };
                if send
                    .send(Bytes::from(request.encode_to_vec()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        let failed = |status: Status| file_failure(&path, user, &status);
        let mut answers = self.call(Method::Write, said).await.map_err(failed)?;
        let chunk = answers
            .message()
            .await
            .map_err(failed)?
            .ok_or_else(|| FileFailed::Unreachable("init said nothing".to_owned()))?;
        wire_files::Entry::decode(chunk.bytes.as_slice())
            .map(from_wire)
            .map_err(|error| FileFailed::Unreachable(error.to_string()))
    }

    pub async fn stat(&self, user: Option<&str>, path: FilePath) -> Result<Entry, FileFailed> {
        let request = wire_files::StatRequest {
            path: path.clone(),
            user: user.map(str::to_owned),
        };
        self.once::<wire_files::Entry>(Method::Stat, request)
            .await
            .map(from_wire)
            .map_err(|status| file_failure(&path, user, &status))
    }

    /// The directory at `path` browsed by init (`Browse`), a page at a time
    /// as each is asked; from an init of a build before it, its List read
    /// whole at once, as before.
    pub async fn listing(
        &self,
        user: Option<&str>,
        path: FilePath,
    ) -> Result<super::Listed, FileFailed> {
        let (ask, said) = mpsc::channel(4);
        let start = wire_files::BrowseRequest {
            request: Some(wire_files::browse_request::Request::Start(
                wire_files::BrowseStart {
                    path: path.clone(),
                    user: user.map(str::to_owned),
                },
            )),
        };
        let _ = ask.send(Bytes::from(start.encode_to_vec())).await;
        let before = |status: Status| status.code() == Code::Unimplemented;
        let refused = |status: Status| match status.code() {
            Code::ResourceExhausted => FileFailed::TooManyOpen,
            _ => file_failure(&path, user, &status),
        };
        let mut answers = match self.call(Method::Browse, said).await {
            Ok(answers) => answers,
            Err(status) if before(status.clone()) => return self.listed_whole(user, path).await,
            Err(status) => return Err(refused(status)),
        };
        let first = match answers.message().await {
            Ok(Some(first)) => first,
            Ok(None) => return Err(cut_short()),
            Err(status) if before(status.clone()) => return self.listed_whole(user, path).await,
            Err(status) => return Err(refused(status)),
        };
        if first.bytes.len() > MOST_ENTRY {
            return Err(more_than_asked());
        }
        let browsed = wire_files::Browsed::decode(first.bytes.as_slice())
            .map_err(|error| FileFailed::Unreachable(error.to_string()))?;
        let Some(wire_files::browsed::Browsed::Directory(_)) = browsed.browsed else {
            return Err(FileFailed::Unreachable(
                "init browsed the directory without saying what it is".to_owned(),
            ));
        };
        Ok(super::Listed(super::Listing::Reach(Box::new(Browsing {
            ask,
            answers,
            path,
            user: user.map(str::to_owned),
            ahead: None,
        }))))
    }

    /// An init's List from before Browse, read whole at once, as before; no
    /// entry larger than any a directory can have is kept.
    async fn listed_whole(
        &self,
        user: Option<&str>,
        path: FilePath,
    ) -> Result<super::Listed, FileFailed> {
        let (send, said) = mpsc::channel(1);
        let request = wire_files::ListRequest {
            path: path.clone(),
            user: user.map(str::to_owned),
        };
        let _ = send.send(Bytes::from(request.encode_to_vec())).await;
        drop(send);
        let failed = |status: Status| file_failure(&path, user, &status);
        let mut answers = self.call(Method::List, said).await.map_err(failed)?;
        let mut entries = std::collections::VecDeque::new();
        while let Some(chunk) = answers.message().await.map_err(failed)? {
            if chunk.bytes.len() > MOST_ENTRY {
                return Err(more_than_asked());
            }
            let entry = wire_files::Entry::decode(chunk.bytes.as_slice())
                .map_err(|error| FileFailed::Unreachable(error.to_string()))?;
            entries.push_back(from_wire(entry));
        }
        Ok(super::Listed(super::Listing::Whole(entries)))
    }

    pub async fn mkdir(
        &self,
        user: Option<&str>,
        path: FilePath,
        mode: Option<u32>,
    ) -> Result<Entry, FileFailed> {
        let request = wire_files::MkdirRequest {
            path: path.clone(),
            mode,
            user: user.map(str::to_owned),
        };
        self.once::<wire_files::Entry>(Method::Mkdir, request)
            .await
            .map(from_wire)
            .map_err(|status| file_failure(&path, user, &status))
    }

    /// `set` in init; an init of a build before it is Unsupported.
    pub async fn set(
        &self,
        user: Option<&str>,
        path: FilePath,
        settings: super::Settings,
    ) -> Result<Entry, FileFailed> {
        let time = |at: Option<std::time::SystemTime>| {
            at.map(|at| {
                let since = at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
                prost_types::Timestamp {
                    seconds: i64::try_from(since.as_secs()).unwrap_or(i64::MAX),
                    nanos: i32::try_from(since.subsec_nanos()).unwrap_or(0),
                }
            })
        };
        let request = wire_files::SetRequest {
            path: path.clone(),
            mode: settings.mode,
            size: settings.size,
            accessed: time(settings.accessed),
            modified: time(settings.modified),
            uid: settings.uid,
            gid: settings.gid,
            user: user.map(str::to_owned),
        };
        self.once::<wire_files::Entry>(Method::Set, request)
            .await
            .map(from_wire)
            .map_err(|status| match status.code() {
                Code::Unimplemented => FileFailed::Unsupported,
                _ => file_failure(&path, user, &status),
            })
    }

    pub async fn remove(
        &self,
        user: Option<&str>,
        path: FilePath,
        recursive: bool,
    ) -> Result<FilePath, FileFailed> {
        let request = wire_files::RemoveRequest {
            path: path.clone(),
            recursive: Some(recursive),
            user: user.map(str::to_owned),
        };
        self.once::<wire_files::RemoveAnswer>(Method::Remove, request)
            .await
            .map(|answer| answer.removed)
            .map_err(|status| file_failure(&path, user, &status))
    }

    pub async fn rename(
        &self,
        user: Option<&str>,
        from: FilePath,
        to: FilePath,
        overwrite: bool,
    ) -> Result<Entry, FileFailed> {
        let request = wire_files::RenameRequest {
            from: from.clone(),
            to,
            overwrite: Some(overwrite),
            user: user.map(str::to_owned),
        };
        self.once::<wire_files::Entry>(Method::Rename, request)
            .await
            .map(from_wire)
            .map_err(|status| file_failure(&from, user, &status))
    }

    pub async fn realpath(
        &self,
        user: Option<&str>,
        path: FilePath,
    ) -> Result<FilePath, FileFailed> {
        let request = wire_files::RealpathRequest {
            path: path.clone(),
            user: user.map(str::to_owned),
        };
        self.once::<wire_files::RealpathAnswer>(Method::Realpath, request)
            .await
            .map(|answer| answer.path)
            .map_err(|status| file_failure(&path, user, &status))
    }
}

fn place(place: Place) -> wire::Place {
    wire::Place {
        at: Some(match place {
            Place::Port { port, address } => wire::place::At::Port(wire::Port {
                port: u32::from(port),
                address,
            }),
            Place::Socket(path) => wire::place::At::Socket(path),
        }),
    }
}

fn kind(kind: i32) -> EntryType {
    match wire_files::EntryType::try_from(kind) {
        Ok(wire_files::EntryType::File) => EntryType::File,
        Ok(wire_files::EntryType::Directory) => EntryType::Directory,
        Ok(wire_files::EntryType::Symlink) => EntryType::Symlink,
        Ok(wire_files::EntryType::Other) | Err(_) => EntryType::Other,
    }
}

fn from_wire(entry: wire_files::Entry) -> Entry {
    let modified = entry.modified.map_or(UNIX_EPOCH, |at| {
        UNIX_EPOCH
            + Duration::from_secs(u64::try_from(at.seconds).unwrap_or(0))
            + Duration::from_nanos(u64::try_from(at.nanos).unwrap_or(0))
    });
    Entry {
        name: entry.name,
        path: entry.path,
        kind: kind(entry.r#type),
        target: entry.target.map(kind),
        size: entry.size,
        mode: entry.mode,
        modified,
        uid: entry.uid,
        gid: entry.gid,
        symlink: entry.symlink,
    }
}

/// A file init opened for this gateway and holds for as long as this lives:
/// dropping it ends what is asked, and init lets the file go.
pub struct Opened {
    ask: mpsc::Sender<Bytes>,
    answers: Streaming<Chunk>,
    path: FilePath,
    user: Option<String>,
}

impl Opened {
    /// At most `length` bytes of the opened file from `offset`.
    pub async fn piece(&mut self, offset: u64, length: u32) -> Result<Bytes, FileFailed> {
        let gone =
            || FileFailed::Unreachable("the file opened in the machine was let go".to_owned());
        let asked = wire_files::OpenRequest {
            request: Some(wire_files::open_request::Request::Piece(
                wire_files::Piece {
                    offset,
                    length: u64::from(length),
                },
            )),
        };
        self.ask
            .send(Bytes::from(asked.encode_to_vec()))
            .await
            .map_err(|_| gone())?;
        let answer = self
            .answers
            .message()
            .await
            .map_err(|status| file_failure(&self.path, self.user.as_deref(), &status))?
            .ok_or_else(gone)?;
        match wire_files::Opened::decode(answer.bytes.as_slice())
            .map_err(|error| FileFailed::Unreachable(error.to_string()))?
            .opened
        {
            // Asked and answered are paired by their order: an answer for
            // another offset than the one asked is a failure, never handed
            // to this read as if it were its piece.
            Some(wire_files::opened::Opened::Piece(read)) if read.offset == offset => {
                Ok(Bytes::from(read.bytes))
            }
            Some(wire_files::opened::Opened::Piece(read)) => Err(FileFailed::Unreachable(format!(
                "init answered the piece at {} of the opened file when the one at {offset} was asked",
                read.offset
            ))),
            _ => Err(FileFailed::Unreachable(
                "init answered a piece of the opened file with something else".to_owned(),
            )),
        }
    }
}

/// The most one entry of a listing is on the wire: a name (255 bytes), a
/// path and a symlink's target (4,096 each) and its status, with room over.
const MOST_ENTRY: usize = 16 << 10;

/// A directory init browses for a gateway: a page asked each time one is
/// wanted, and nothing sent but what is asked.
pub struct Browsing {
    ask: mpsc::Sender<Bytes>,
    answers: Streaming<Chunk>,
    path: FilePath,
    user: Option<String>,
    /// How many the page asked for and not yet taken may hold: one page is
    /// asked ahead, so that it is on its way when the next is wanted.
    ahead: Option<usize>,
}

impl Browsing {
    async fn asked(&mut self, most: usize) -> bool {
        let asked = wire_files::BrowseRequest {
            request: Some(wire_files::browse_request::Request::Page(
                wire_files::PageAsk {
                    most: u32::try_from(most).unwrap_or(u32::MAX),
                },
            )),
        };
        let sent = self.ask.send(Bytes::from(asked.encode_to_vec())).await;
        self.ahead = Some(most);
        sent.is_ok()
    }

    /// The next page, of at most `most` entries (at most as many as the page
    /// asked ahead may hold): one that has more, or a larger message than so
    /// many entries can make, is refused before it is kept. The page after it
    /// is asked for at once: at most one page waits on the way.
    pub async fn page(&mut self, most: usize) -> Result<Vec<Entry>, FileFailed> {
        if self.ahead.is_none() && !self.asked(most).await {
            return Err(cut_short());
        }
        let most = self.ahead.take().unwrap_or(most);
        let chunk = match self.answers.message().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => return Err(cut_short()),
            Err(status) => return Err(file_failure(&self.path, self.user.as_deref(), &status)),
        };
        if chunk.bytes.len() > most.saturating_mul(MOST_ENTRY).max(MOST_ENTRY) {
            return Err(more_than_asked());
        }
        let browsed = wire_files::Browsed::decode(chunk.bytes.as_slice())
            .map_err(|error| FileFailed::Unreachable(error.to_string()))?;
        let Some(wire_files::browsed::Browsed::Page(page)) = browsed.browsed else {
            return Err(FileFailed::Unreachable("init sent no page".to_owned()));
        };
        if page.entries.len() > most
            || page
                .entries
                .iter()
                .any(|entry| entry.encoded_len() > MOST_ENTRY)
        {
            return Err(more_than_asked());
        }
        if !page.entries.is_empty() {
            let _ = self.asked(most).await;
        }
        Ok(page.entries.into_iter().map(from_wire).collect())
    }
}

fn cut_short() -> FileFailed {
    FileFailed::Unreachable("the listing was cut short".to_owned())
}

fn more_than_asked() -> FileFailed {
    FileFailed::Unreachable("init sent more than was asked".to_owned())
}

fn file_failure(path: &[u8], user: Option<&str>, status: &Status) -> FileFailed {
    let path = path.to_vec();
    match (status.code(), status.message()) {
        (Code::InvalidArgument, "the machine has no such user") => {
            FileFailed::NoSuchUser(user.unwrap_or_default().to_owned())
        }
        (Code::NotFound, _) => FileFailed::NotFound(path),
        (Code::PermissionDenied, _) => FileFailed::Denied(path),
        (Code::ResourceExhausted, _) => FileFailed::NoSpace(path),
        (Code::FailedPrecondition, "this is a directory") => FileFailed::IsDirectory(path),
        (Code::FailedPrecondition, "a part of the path is not a directory") => {
            FileFailed::NotDirectory(path)
        }
        (Code::FailedPrecondition, "the directory is not empty") => FileFailed::NotEmpty(path),
        (Code::FailedPrecondition, "only a regular file can be read or written this way") => {
            FileFailed::NotRegular(path)
        }
        (Code::FailedPrecondition, "the path is in use, as a mount point is") => {
            FileFailed::Busy(path)
        }
        (Code::FailedPrecondition, "the two paths are on different file systems") => {
            FileFailed::CrossDevice(path)
        }
        (Code::FailedPrecondition, "the file system cannot be written") => {
            FileFailed::ReadOnly(path)
        }
        (Code::FailedPrecondition, message) if message == super::NO_NEW_FILE => {
            FileFailed::NoNewFile(path)
        }
        (Code::FailedPrecondition, _) => FileFailed::Exists(path),
        (Code::InvalidArgument, "symlinks on the path lead in a circle") => FileFailed::Loop(path),
        (Code::InvalidArgument, "a name on the path is too long") => FileFailed::TooLong(path),
        (Code::InvalidArgument, _) => FileFailed::BadPath,
        (Code::Unavailable, "the disk under the file system failed") => FileFailed::IoError(path),
        (_, message) => FileFailed::Unreachable(message.to_owned()),
    }
}

/// The user init says the machine does not have, when that is its answer.
fn no_such_user(status: &tonic::Status) -> Option<String> {
    virtax_program::failure_detail::<wire::NoSuchUser>(status, "virtax.init.NoSuchUser")
        .map(|missing| missing.user)
}

#[cfg(test)]
mod failing {
    use super::*;

    /// A new file a file system cannot put only where nothing is reaches the
    /// person in those words, never as something already at the path.
    #[test]
    fn a_new_file_a_file_system_cannot_put_alone_is_said_in_its_own_words() {
        let status = Status::failed_precondition(super::super::NO_NEW_FILE);
        let failed = file_failure(b"/lock", None, &status);
        assert_eq!(failed, FileFailed::NoNewFile(b"/lock".to_vec()));
        assert_eq!(failed.to_string(), super::super::NO_NEW_FILE);
        let other = Status::failed_precondition("something else");
        assert_eq!(
            file_failure(b"/lock", None, &other),
            FileFailed::Exists(b"/lock".to_vec())
        );
    }
}

#[cfg(test)]
mod keeping {
    use super::*;

    fn exec(keep: bool) -> Exec {
        Exec {
            command: vec!["/bin/sh".to_owned()],
            cwd: None,
            env: std::collections::BTreeMap::new(),
            user: Some("root".to_owned()),
            terminal: None,
            timeout: None,
            keep,
            name: None,
        }
    }

    #[test]
    fn init_is_told_to_keep_what_is_kept_and_nothing_else() {
        assert_eq!(first_request(exec(true)).keep, Some(true));
        assert_eq!(first_request(exec(false)).keep, None);
    }
}

#[cfg(test)]
mod gone {
    use std::time::{Duration, Instant};

    use tonic::{Response, Status};

    use super::proto::reach_server::{Reach, ReachServer};
    use super::proto::{CallRequest, Chunk};
    use super::worker_channel;
    use virtax_program::testing::Relay;

    /// A worker whose every call answers one chunk and then nothing more.
    struct Worker;

    #[tonic::async_trait]
    impl Reach for Worker {
        async fn call(
            &self,
            _: tonic::Request<tonic::Streaming<CallRequest>>,
        ) -> Result<
            Response<
                std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<Chunk, Status>> + Send>>,
            >,
            Status,
        > {
            let first = tokio_stream::once(Ok(Chunk {
                bytes: prost::Message::encode_to_vec(&super::wire::Written {
                    written: Some(super::wire::written::Written::Output(b"first".to_vec())),
                }),
            }));
            Ok(Response::new(Box::pin(tokio_stream::StreamExt::chain(
                first,
                tokio_stream::pending(),
            ))))
        }
    }

    /// A command in a machine whose worker goes silent, as one whose host
    /// lost power does, after it wrote: the caller is given what it wrote,
    /// then within seconds that the worker is unavailable, and not an end
    /// with nothing said.
    #[tokio::test]
    async fn a_command_in_a_machine_whose_worker_goes_silent_ends_unavailable_within_seconds() {
        let listener = tokio::net::TcpListener::bind((virtax_program::testing::loopback(), 0))
            .await
            .expect("a port");
        let at = listener.local_addr().expect("its address");
        tokio::spawn(async move {
            virtax_program::server()
                .add_service(ReachServer::new(Worker))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        let relay = Relay::to(at).await;
        let channel = worker_channel(format!("http://{}", relay.at))
            .await
            .expect("the worker is reached");
        let answers = super::ReachClient::new(channel)
            .call(tokio_stream::iter(vec![CallRequest::default()]))
            .await
            .expect("the call is taken")
            .into_inner();
        let mut written = super::relayed(
            answers,
            virtax_machine::MachineId::from("mch_a"),
            relay.at.to_string(),
        );
        assert_eq!(
            written.recv().await,
            Some(super::Written::Output(bytes::Bytes::from_static(b"first")))
        );
        relay.silence();
        let silenced = Instant::now();
        let last = tokio::time::timeout(Duration::from_secs(20), written.recv())
            .await
            .expect("the command's stream ends within seconds of the worker going silent");
        assert_eq!(last, Some(super::Written::Unavailable));
        assert!(
            silenced.elapsed() < Duration::from_secs(12),
            "it ended after {:?}",
            silenced.elapsed()
        );
        assert_eq!(written.recv().await, None, "nothing comes after");
    }

    /// A request into a machine whose worker goes silent, as one whose host
    /// lost power does, fails as unavailable within seconds.
    #[tokio::test]
    async fn a_request_into_a_machine_whose_worker_goes_silent_fails_within_seconds() {
        let listener = tokio::net::TcpListener::bind((virtax_program::testing::loopback(), 0))
            .await
            .expect("a port");
        let at = listener.local_addr().expect("its address");
        tokio::spawn(async move {
            virtax_program::server()
                .add_service(ReachServer::new(Worker))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        let relay = Relay::to(at).await;
        let channel = worker_channel(format!("http://{}", relay.at))
            .await
            .expect("the worker is reached");
        let mut answers = super::ReachClient::new(channel)
            .call(tokio_stream::iter(vec![CallRequest::default()]))
            .await
            .expect("the call is taken")
            .into_inner();
        let first = answers
            .message()
            .await
            .expect("a chunk")
            .expect("not the end");
        assert!(!first.bytes.is_empty());
        relay.silence();
        let silenced = Instant::now();
        let ended = tokio::time::timeout(Duration::from_secs(20), answers.message())
            .await
            .expect("the request ends within seconds of the worker going silent");
        let status = virtax_program::unavailable_when_gone(ended.expect_err("it fails"));
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
        assert!(
            silenced.elapsed() < Duration::from_secs(12),
            "it ended after {:?}",
            silenced.elapsed()
        );
    }
}

/// Passes what comes from the machine to `writing`, until it ends there: a
/// call that breaks, or an answer that cannot be read, cuts the connection
/// (its reader reads a reset, `cut` is marked first), never ends it as if it
/// were whole.
async fn from_the_machine<S>(
    mut answers: S,
    mut writing: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    cut: std::sync::Arc<std::sync::atomic::AtomicBool>,
) where
    S: tokio_stream::Stream<Item = Result<Chunk, Status>> + Unpin,
{
    loop {
        let said = match answers.next().await {
            Some(Ok(chunk)) => wire::Chunk::decode(chunk.bytes.as_slice()).ok(),
            None => {
                let _ = writing.shutdown().await;
                return;
            }
            Some(Err(status)) => {
                tracing::debug!(%status, "a forwarded connection's call broke");
                None
            }
        };
        let Some(said) = said else {
            cut.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = writing.shutdown().await;
            return;
        };
        if said.ended {
            let _ = writing.shutdown().await;
            continue;
        }
        if writing.write_all(&said.bytes).await.is_err() {
            return;
        }
    }
}

/// A connection forwarded into the machine, read as it came: where its call
/// broke it reads a reset, never the end that a whole one reads, so that
/// what it is passed to is cut too (an SSH channel closed without its EOF).
struct Cuttable {
    pipe: tokio::io::DuplexStream,
    cut: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl tokio::io::AsyncRead for Cuttable {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let read = std::task::ready!(std::pin::Pin::new(&mut self.pipe).poll_read(cx, buf));
        let ended = read.is_ok() && buf.filled().len() == before && buf.remaining() > 0;
        std::task::Poll::Ready(
            match ended && self.cut.load(std::sync::atomic::Ordering::SeqCst) {
                true => Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "the call into the machine broke",
                )),
                false => read,
            },
        )
    }
}

impl tokio::io::AsyncWrite for Cuttable {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.pipe).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.pipe).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.pipe).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod forwarded_tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    fn chunk(bytes: &[u8]) -> Result<Chunk, Status> {
        Ok(Chunk {
            bytes: wire::Chunk {
                bytes: bytes.to_vec(),
                ended: false,
                cut: false,
            }
            .encode_to_vec(),
        })
    }

    async fn read(answers: Vec<Result<Chunk, Status>>) -> (Vec<u8>, std::io::Result<usize>) {
        let (ours, theirs) = tokio::io::duplex(64);
        let cut = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (_reading, writing) = tokio::io::split(ours);
        tokio::spawn(from_the_machine(
            tokio_stream::iter(answers),
            writing,
            std::sync::Arc::clone(&cut),
        ));
        let mut connection = Cuttable { pipe: theirs, cut };
        let mut got = Vec::new();
        let mut buffer = [0; 16];
        loop {
            match connection.read(&mut buffer).await {
                Ok(0) => return (got, Ok(0)),
                Ok(count) => got.extend_from_slice(&buffer[..count]),
                Err(error) => return (got, Err(error)),
            }
        }
    }

    /// A forwarded connection whose call into the machine ends there reads
    /// all it carried, then its end.
    #[tokio::test]
    async fn a_forwarded_connection_that_ended_in_the_machine_reads_its_end() {
        let (got, ended) = read(vec![chunk(b"all "), chunk(b"of it")]).await;
        assert_eq!(got, b"all of it");
        assert_eq!(ended.unwrap(), 0);
    }

    /// A tunnel with halves whose far end ended what it sends reads its end
    /// there, while its call is still open for what the client sends on.
    #[tokio::test]
    async fn a_forwarded_connection_reads_its_end_where_the_machine_s_end_ended_its_own() {
        let ended = Ok(Chunk {
            bytes: wire::Chunk {
                bytes: Vec::new(),
                ended: true,
                cut: false,
            }
            .encode_to_vec(),
        });
        let (ours, theirs) = tokio::io::duplex(64);
        let cut = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (_reading, writing) = tokio::io::split(ours);
        let answers = tokio_stream::iter(vec![chunk(b"hi"), ended]).chain(tokio_stream::pending());
        tokio::spawn(from_the_machine(
            Box::pin(answers),
            writing,
            std::sync::Arc::clone(&cut),
        ));
        let mut connection = Cuttable { pipe: theirs, cut };
        let mut got = Vec::new();
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            connection.read_to_end(&mut got),
        )
        .await
        .expect("the end is read while the call is open");
        assert_eq!(read.unwrap(), 2);
        assert_eq!(got, b"hi");
    }

    /// One whose call broke reads what came, then a reset, never an end, so
    /// that the SSH channel it is bridged to is closed without its EOF.
    #[tokio::test]
    async fn a_forwarded_connection_whose_call_broke_reads_a_reset_not_its_end() {
        for broken in [
            Err(Status::unavailable("the worker went away")),
            Ok(Chunk {
                bytes: vec![0xff; 3],
            }),
        ] {
            let (got, ended) = read(vec![chunk(b"some"), broken]).await;
            assert_eq!(got, b"some");
            assert_eq!(
                ended.map_err(|error| error.kind()),
                Err(std::io::ErrorKind::ConnectionReset)
            );
        }
    }
}
