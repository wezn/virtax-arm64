use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::pin::Pin;
use std::time::UNIX_EPOCH;

use bytes::{Buf, BufMut, Bytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::{Stream, StreamExt};
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};
use virtax_ingress::gateway::inside::reach::proto as worker;
use virtax_ingress::gateway::inside::{
    AcceptFailed, Backend, ConnectionId, Entry, EntryType, Exec, ExecFailed, Exited, FileFailed,
    Files, Init, ListenFailed, Opening, Place, Signal, Size, TunnelFailed, Typed, Written,
};
use virtax_init_proto::files as wire_files;
use virtax_init_proto::init as wire;
use virtax_machine::MachineId;

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

const WAITING: usize = 64;
const PIECE: usize = 32 * 1024;

/// A file in the fake init's root that makes its Files a build from before
/// `Open`, which answers it UNIMPLEMENTED.
pub const BEFORE_OPEN: &str = ".before-open";

/// A file in the fake init's root that makes it hold as many files open as it
/// may: Open answers RESOURCE_EXHAUSTED.
pub const ALL_HELD: &str = ".all-held";

/// A file in the fake init's root that makes it answer each piece of an
/// opened file as if it were the piece after: its offset is not the one asked.
pub const OTHER_OFFSET: &str = ".other-offset";

/// A file in the fake init's root that makes a listing break after its
/// first names, as one does when the machine's worker stops answering.
pub const CUT_LISTING: &str = ".cut-listing";

/// A file in the fake init's root that makes a listing give, after its
/// names, one entry larger than any a directory can have.
pub const HUGE_ENTRY: &str = ".huge-entry";

/// A file in the fake init's root that makes it a build from before
/// `Browse` (UNIMPLEMENTED), whose directories are listed whole with List.
pub const BEFORE_BROWSE: &str = ".before-browse";

/// How many names a listing gives before it breaks, under CUT_LISTING.
pub const LISTED_BEFORE_THE_CUT: usize = 150;

/// A file in the fake init's root that makes it answer a read with a byte
/// more than was asked, as an init that is not one might.
pub const MORE_THAN_ASKED: &str = ".more-than-asked";

/// A file in the fake init's root that makes it a build from before
/// `Forget` (UNIMPLEMENTED); each time it is asked, a line is put in
/// FORGET_ASKED.
pub const BEFORE_FORGET: &str = ".before-forget";

/// The file in the fake init's root where it puts a line for each Forget it
/// is asked, the name asked for, or `unknown` when it is of a build before.
pub const FORGET_ASKED: &str = ".forget-asked";

pub async fn start(address: IpAddr, root: PathBuf) -> SocketAddr {
    let before_open = root.join(BEFORE_OPEN);
    let forgetting = root.clone();
    let init = Backend::fake(root).init(&MachineId::from("m1"));
    let inside = TcpListener::bind(SocketAddr::new(address, 0))
        .await
        .unwrap();
    let init_at = inside.local_addr().unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(wire::init_server::InitServer::new(FakeInit(
                init.clone(),
                forgetting,
            )))
            .add_service(wire_files::files_server::FilesServer::new(FakeFiles(
                init.files(None),
                before_open,
            )))
            .serve_with_incoming(TcpListenerStream::new(inside)),
    );
    let reach_at = SocketAddr::new(address, virtax_cluster::ports::WORKERS);
    let reach = TcpListener::bind(reach_at).await.unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(worker::reach_server::ReachServer::new(FakeWorker {
                init_at,
            }))
            .serve_with_incoming(TcpListenerStream::new(reach)),
    );
    reach_at
}

#[derive(Debug, Clone, Copy, Default)]
struct Raw;

impl Codec for Raw {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Raw;
    type Decoder = Raw;

    fn encoder(&mut self) -> Raw {
        Raw
    }

    fn decoder(&mut self) -> Raw {
        Raw
    }
}

impl Encoder for Raw {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(item);
        Ok(())
    }
}

impl Decoder for Raw {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        let remaining = src.remaining();
        Ok(Some(src.copy_to_bytes(remaining)))
    }
}

struct FakeWorker {
    init_at: SocketAddr,
}

#[tonic::async_trait]
impl worker::reach_server::Reach for FakeWorker {
    async fn call(
        &self,
        request: Request<Streaming<worker::CallRequest>>,
    ) -> Result<Response<Answers<worker::Chunk>>, Status> {
        if request
            .metadata()
            .get("authorization")
            .is_none_or(|proof| proof.to_str().ok() != Some("Bearer node key"))
        {
            return Err(Status::permission_denied(
                "the call does not carry the cluster's node key",
            ));
        }
        let mut said = request.into_inner();
        let Some(worker::CallRequest {
            request: Some(worker::call_request::Request::Start(start)),
        }) = said.message().await?
        else {
            return Err(Status::invalid_argument(
                "a call starts with its machine and method",
            ));
        };
        match start.machine.as_str() {
            "m1" => {}
            "paused" => {
                return Err(Status::failed_precondition(
                    "the machine cannot do this in the phase it is in",
                ));
            }
            "silent" => return Err(Status::unavailable("nothing inside the machine answers")),
            _ => return Err(Status::not_found("no such machine")),
        }
        let path = PathAndQuery::try_from(start.method)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let chunks = said.filter_map(|said| match said {
            Ok(worker::CallRequest {
                request: Some(worker::call_request::Request::Chunk(chunk)),
            }) => Some(Bytes::from(chunk.bytes)),
            _ => None,
        });
        let channel = Endpoint::from_shared(format!("http://{}", self.init_at))
            .map_err(|error| Status::internal(error.to_string()))?
            .connect()
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready()
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let answers = grpc
            .streaming(Request::new(chunks), path, Raw)
            .await?
            .into_inner()
            .map(|answer| {
                answer.map(|bytes| worker::Chunk {
                    bytes: bytes.to_vec(),
                })
            });
        Ok(Response::new(Box::pin(answers)))
    }
}

struct FakeInit(Init, PathBuf);

impl FakeInit {
    fn asked_to_forget(&self, line: &str) {
        use std::io::Write;
        let mut asked = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.1.join(FORGET_ASKED))
            .expect("the fake init's root takes a file");
        writeln!(asked, "{line}").expect("the line is written");
    }
}

fn exec_status(failed: ExecFailed) -> Status {
    match failed {
        ExecFailed::NoSuchUser(_) => Status::invalid_argument("the machine has no such user"),
        ExecFailed::Unreachable(reason) => Status::unavailable(reason.to_string()),
    }
}

fn pipe<M: Send + 'static>(
    connection: virtax_ingress::gateway::inside::Connection,
    mut sent: Streaming<M>,
    bytes_of: fn(M) -> Option<Vec<u8>>,
) -> Answers<wire::Chunk> {
    let (mut reading, mut writing) = tokio::io::split(connection);
    tokio::spawn(async move {
        while let Ok(Some(said)) = sent.message().await {
            if let Some(bytes) = bytes_of(said)
                && writing.write_all(&bytes).await.is_err()
            {
                return;
            }
        }
        let _ = writing.shutdown().await;
    });
    let (answer, answers) = mpsc::channel(WAITING);
    tokio::spawn(async move {
        let mut buffer = vec![0; PIECE];
        loop {
            match reading.read(&mut buffer).await {
                Ok(0) => return,
                // As init answers a connection inside that broke: a failure,
                // never the end of what it carried.
                Err(error) => {
                    let _ = answer
                        .send(Err(Status::unavailable(error.to_string())))
                        .await;
                    return;
                }
                Ok(read) => {
                    let chunk = wire::Chunk {
                        bytes: buffer[..read].to_vec(),
                        ended: false,
                        cut: false,
                    };
                    if answer.send(Ok(chunk)).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    Box::pin(ReceiverStream::new(answers))
}

fn place(place: Option<wire::Place>) -> Result<Place, Status> {
    match place.and_then(|place| place.at) {
        Some(wire::place::At::Port(port)) => Ok(Place::Port {
            port: u16::try_from(port.port).map_err(|_| Status::invalid_argument("no such port"))?,
            address: port.address,
        }),
        Some(wire::place::At::Socket(path)) => Ok(Place::Socket(path)),
        None => Err(Status::invalid_argument("no place")),
    }
}

#[tonic::async_trait]
impl wire::init_server::Init for FakeInit {
    async fn forget(
        &self,
        request: Request<wire::ForgetRequest>,
    ) -> Result<Response<wire::ForgetAnswer>, Status> {
        if self.1.join(BEFORE_FORGET).exists() {
            self.asked_to_forget("unknown");
            return Err(Status::unimplemented("no such method"));
        }
        let name = request.into_inner().exec;
        self.asked_to_forget(&name);
        match self.0.forget(&name).await {
            virtax_ingress::gateway::inside::Forgot::Forgotten => {
                Ok(Response::new(wire::ForgetAnswer { forgotten: true }))
            }
            virtax_ingress::gateway::inside::Forgot::Runs => {
                Ok(Response::new(wire::ForgetAnswer { forgotten: false }))
            }
            _ => Err(Status::not_found(
                "no command of that name is kept in the machine",
            )),
        }
    }

    async fn exec(
        &self,
        request: Request<Streaming<wire::ExecRequest>>,
    ) -> Result<Response<Answers<wire::Written>>, Status> {
        let mut said = request.into_inner();
        let first = said
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("no command"))?;
        let mut env: std::collections::BTreeMap<String, String> = first.env.into_iter().collect();
        if first.keep == Some(true) {
            env.insert("VIRTAX_TRY_KEPT".to_owned(), "kept".to_owned());
        }
        let exec = Exec {
            command: first.command,
            cwd: first.cwd,
            env,
            user: first.user,
            terminal: first.terminal.map(|terminal| Size {
                columns: terminal.columns,
                rows: terminal.rows,
            }),
            timeout: first.timeout.map(std::time::Duration::from_secs_f64),
            keep: first.keep.unwrap_or(false),
            name: first.name,
        };
        let (typing, typed) = mpsc::channel(WAITING);
        tokio::spawn(async move {
            while let Ok(Some(said)) = said.message().await {
                let Some(typed) = said.typed.and_then(|typed| typed.typed) else {
                    continue;
                };
                let typed = match typed {
                    wire::typed::Typed::Chunk(chunk) => Typed::Chunk(chunk.bytes.into()),
                    wire::typed::Typed::Resize(size) => Typed::Resize(Size {
                        columns: size.columns,
                        rows: size.rows,
                    }),
                    wire::typed::Typed::Signal(signal) => match wire::Signal::try_from(signal) {
                        Ok(wire::Signal::Int) => Typed::Signal(Signal::Int),
                        Ok(wire::Signal::Term) => Typed::Signal(Signal::Term),
                        Ok(wire::Signal::Kill) => Typed::Signal(Signal::Kill),
                        Ok(wire::Signal::Hup) => Typed::Signal(Signal::Hup),
                        Err(_) => continue,
                    },
                    wire::typed::Typed::End(_) => Typed::End,
                };
                if typing.send(typed).await.is_err() {
                    return;
                }
            }
        });
        let written = self.0.exec(exec, typed).await.map_err(exec_status)?;
        let answers = ReceiverStream::new(written).map(|written| {
            Ok(wire::Written {
                written: Some(match written {
                    Written::Output(bytes) => wire::written::Written::Output(bytes.to_vec()),
                    Written::Errors(bytes) => wire::written::Written::Errors(bytes.to_vec()),
                    Written::Exited(exited) => wire::written::Written::Exited(wire::Exited {
                        exited: Some(match exited {
                            Exited::Code(code) => wire::exited::Exited::Code(code),
                            Exited::Signal(signal) => wire::exited::Exited::Signal(signal),
                        }),
                    }),
                    Written::Taken => wire::written::Written::Taken(wire::Taken {}),
                    Written::Joined(read) => wire::written::Written::Joined(wire::Joined { read }),
                    Written::Missed(gone) => wire::written::Written::Missed(gone),
                    Written::Unavailable => {
                        return Err(Status::unavailable(
                            virtax_ingress::gateway::inside::WORKER_DOES_NOT_ANSWER,
                        ));
                    }
                }),
            })
        });
        Ok(Response::new(Box::pin(answers)))
    }

    async fn tunnel(
        &self,
        request: Request<Streaming<wire::TunnelRequest>>,
    ) -> Result<Response<Answers<wire::Chunk>>, Status> {
        let mut said = request.into_inner();
        let first = said
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("no place"))?;
        let connection = self
            .0
            .tunnel(place(first.to)?, first.r#as)
            .await
            .map_err(|failed| match failed {
                TunnelFailed::NothingListens => {
                    Status::not_found("nothing listens there inside the machine")
                }
                TunnelFailed::NoSuchUser(user) => no_such_user(user),
                TunnelFailed::Unreachable(reason) => Status::unavailable(reason.to_string()),
            })?;
        Ok(Response::new(pipe(connection, said, |said| {
            said.sent.map(|chunk| chunk.bytes)
        })))
    }

    async fn listen(
        &self,
        request: Request<wire::ListenRequest>,
    ) -> Result<Response<Answers<wire::ListenAnswer>>, Status> {
        let request = request.into_inner();
        let at = place(request.at)?;
        let listening = match (request.r#for, at) {
            (Some(user), Place::Socket(path)) => self.0.listen_for(path, user).await,
            (Some(_), Place::Port { .. }) => {
                return Err(Status::invalid_argument("only a socket is for a user"));
            }
            (None, at) => self.0.listen(at, request.r#as).await,
        };
        let arrivals = listening.map_err(|failed| match failed {
            ListenFailed::InUse => {
                Status::failed_precondition("something inside the machine listens there already")
            }
            ListenFailed::NotAllowed(user) => virtax_program::failure(
                tonic::Code::PermissionDenied,
                "the user may not listen there",
                "virtax.init.NotAllowed",
                &wire::NotAllowed { user },
            ),
            ListenFailed::NoSuchUser(user) => no_such_user(user),
            ListenFailed::Unreachable(reason) => Status::unavailable(reason.to_string()),
        })?;
        let answers = ReceiverStream::new(arrivals).map(|arrived| {
            Ok(wire::ListenAnswer {
                connection: arrived.connection.0,
                from: arrived.from,
            })
        });
        Ok(Response::new(Box::pin(answers)))
    }

    async fn accept(
        &self,
        request: Request<Streaming<wire::AcceptRequest>>,
    ) -> Result<Response<Answers<wire::Chunk>>, Status> {
        let mut said = request.into_inner();
        let first = said
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("no connection"))?;
        let connection = self
            .0
            .accept(ConnectionId(first.connection))
            .await
            .map_err(|failed| match failed {
                AcceptFailed::NoSuchConnection(_) => {
                    Status::not_found("no such connection waits to be taken")
                }
                AcceptFailed::Unreachable(reason) => Status::unavailable(reason.to_string()),
            })?;
        Ok(Response::new(pipe(connection, said, |said| {
            said.sent.map(|chunk| chunk.bytes)
        })))
    }
}

struct FakeFiles(Files, PathBuf);

fn file_status(failed: FileFailed) -> Status {
    let reason = failed.to_string();
    match failed {
        FileFailed::NotFound(_) => Status::not_found(reason),
        FileFailed::Denied(_) => Status::permission_denied(reason),
        FileFailed::Exists(_)
        | FileFailed::IsDirectory(_)
        | FileFailed::NotDirectory(_)
        | FileFailed::NotEmpty(_)
        | FileFailed::NotRegular(_)
        | FileFailed::Busy(_)
        | FileFailed::CrossDevice(_)
        | FileFailed::ReadOnly(_)
        | FileFailed::NoNewFile(_) => Status::failed_precondition(reason),
        FileFailed::Loop(_)
        | FileFailed::TooLong(_)
        | FileFailed::BadPath
        | FileFailed::SizeMismatch { .. }
        | FileFailed::NoSuchUser(_) => Status::invalid_argument(reason),
        FileFailed::NoSpace(_) | FileFailed::TooManyOpen => Status::resource_exhausted(reason),
        FileFailed::IoError(_) | FileFailed::Unreachable(_) => Status::unavailable(reason),
        FileFailed::Unsupported => Status::unimplemented(reason),
    }
}

fn kind(kind: EntryType) -> wire_files::EntryType {
    match kind {
        EntryType::File => wire_files::EntryType::File,
        EntryType::Directory => wire_files::EntryType::Directory,
        EntryType::Symlink => wire_files::EntryType::Symlink,
        EntryType::Other => wire_files::EntryType::Other,
    }
}

fn entry(entry: Entry) -> wire_files::Entry {
    let since = entry
        .modified
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    wire_files::Entry {
        name: entry.name,
        path: entry.path,
        r#type: kind(entry.kind) as i32,
        target: entry.target.map(|target| kind(target) as i32),
        size: entry.size,
        mode: entry.mode,
        modified: Some(prost_types::Timestamp {
            seconds: i64::try_from(since.as_secs()).unwrap_or(i64::MAX),
            nanos: i32::try_from(since.subsec_nanos()).unwrap_or(0),
        }),
        uid: entry.uid,
        gid: entry.gid,
        symlink: entry.symlink,
    }
}

#[tonic::async_trait]
impl wire_files::files_server::Files for FakeFiles {
    async fn open(
        &self,
        request: Request<Streaming<wire_files::OpenRequest>>,
    ) -> Result<Response<Answers<wire_files::Opened>>, Status> {
        if self.1.exists() {
            return Err(Status::unimplemented("unknown method Open"));
        }
        if self.1.with_file_name(ALL_HELD).exists() {
            return Err(Status::resource_exhausted(
                "too many files are held open in the machine",
            ));
        }
        let mut asked = request.into_inner();
        let Some(wire_files::OpenRequest {
            request: Some(wire_files::open_request::Request::Start(start)),
        }) = asked.message().await?
        else {
            return Err(Status::invalid_argument("an open begins with its path"));
        };
        let Opening::Held(mut held) = self.0.open(start.path).await.map_err(file_status)? else {
            return Err(Status::unimplemented("unknown method Open"));
        };
        let (answers, answered) = mpsc::channel(4);
        let _ = answers
            .send(Ok(wire_files::Opened {
                opened: Some(wire_files::opened::Opened::Entry(entry(
                    held.entry().clone(),
                ))),
            }))
            .await;
        let other_offset = self.1.with_file_name(OTHER_OFFSET);
        tokio::spawn(async move {
            while let Ok(Some(wire_files::OpenRequest {
                request: Some(wire_files::open_request::Request::Piece(piece)),
            })) = asked.message().await
            {
                let length = u32::try_from(piece.length).unwrap_or(u32::MAX);
                let answer = held
                    .piece(piece.offset, length)
                    .await
                    .map(|bytes| wire_files::Opened {
                        opened: Some(wire_files::opened::Opened::Piece(wire_files::PieceRead {
                            offset: piece.offset + u64::from(other_offset.exists()),
                            bytes: bytes.to_vec(),
                        })),
                    })
                    .map_err(file_status);
                if answers.send(answer).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(answered))))
    }

    async fn read(
        &self,
        request: Request<wire_files::ReadRequest>,
    ) -> Result<Response<Answers<wire_files::Read>>, Status> {
        let request = request.into_inner();
        let more = self.1.with_file_name(MORE_THAN_ASKED).exists();
        let mut contents = self
            .0
            .read(request.path, request.offset, request.length)
            .await
            .map_err(file_status)?;
        if more {
            let mut bytes = contents.bytes.to_vec();
            let past = usize::try_from(request.length.unwrap_or(0)).unwrap() + 1;
            bytes.resize(past.max(bytes.len() + 1), b'+');
            contents.bytes = bytes.into();
        }
        let sent = contents.bytes.len() as u64;
        let mut said = vec![Ok(wire_files::Read {
            read: Some(wire_files::read::Read::Entry(entry(contents.entry))),
        })];
        said.extend(contents.bytes.chunks(PIECE).map(|piece| {
            Ok(wire_files::Read {
                read: Some(wire_files::read::Read::Chunk(wire_files::Chunk {
                    bytes: piece.to_vec(),
                })),
            })
        }));
        said.push(Ok(wire_files::Read {
            read: Some(wire_files::read::Read::End(wire_files::End { sent })),
        }));
        Ok(Response::new(Box::pin(tokio_stream::iter(said))))
    }

    async fn write(
        &self,
        request: Request<Streaming<wire_files::WriteRequest>>,
    ) -> Result<Response<wire_files::Entry>, Status> {
        let mut said = request.into_inner();
        let first = said
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("no path"))?;
        let (sending, bytes) = mpsc::channel(WAITING);
        if let Some(chunk) = first.bytes {
            let _ = sending.send(Bytes::from(chunk.bytes)).await;
        }
        tokio::spawn(async move {
            while let Ok(Some(said)) = said.message().await {
                if let Some(chunk) = said.bytes
                    && sending.send(Bytes::from(chunk.bytes)).await.is_err()
                {
                    return;
                }
            }
        });
        self.0
            .write(
                first.path,
                first.mode,
                first.size,
                first.new.unwrap_or(false),
                bytes,
            )
            .await
            .map(|written| Response::new(entry(written)))
            .map_err(file_status)
    }

    async fn stat(
        &self,
        request: Request<wire_files::StatRequest>,
    ) -> Result<Response<wire_files::Entry>, Status> {
        self.0
            .stat(request.into_inner().path)
            .await
            .map(|found| Response::new(entry(found)))
            .map_err(file_status)
    }

    async fn list(
        &self,
        request: Request<wire_files::ListRequest>,
    ) -> Result<Response<Answers<wire_files::Entry>>, Status> {
        let mut listed = self
            .0
            .listing(request.into_inner().path)
            .await
            .map_err(file_status)?;
        let mut entries = Vec::new();
        loop {
            let page = listed.page(100).await.map_err(file_status)?;
            if page.is_empty() {
                break;
            }
            entries.extend(page.into_iter().map(|found| Ok(entry(found))));
        }
        if self.1.with_file_name(HUGE_ENTRY).exists() {
            entries.push(Ok(wire_files::Entry {
                name: vec![b'n'; 64 << 10],
                ..wire_files::Entry::default()
            }));
        }
        if self.1.with_file_name(CUT_LISTING).exists() {
            entries.truncate(LISTED_BEFORE_THE_CUT);
            entries.push(Err(Status::unavailable(
                "the machine's vmm cannot be reached",
            )));
        }
        Ok(Response::new(Box::pin(tokio_stream::iter(entries))))
    }

    async fn browse(
        &self,
        request: Request<Streaming<wire_files::BrowseRequest>>,
    ) -> Result<Response<Answers<wire_files::Browsed>>, Status> {
        if self.1.exists() || self.1.with_file_name(BEFORE_BROWSE).exists() {
            return Err(Status::unimplemented("unknown method Browse"));
        }
        let mut asked = request.into_inner();
        let Some(wire_files::BrowseRequest {
            request: Some(wire_files::browse_request::Request::Start(start)),
        }) = asked.message().await?
        else {
            return Err(Status::invalid_argument("a browse begins with its path"));
        };
        let itself = self.0.stat(start.path.clone()).await.map_err(file_status)?;
        let mut listed = self.0.listing(start.path).await.map_err(file_status)?;
        let (answers, answered) = mpsc::channel(4);
        let _ = answers
            .send(Ok(wire_files::Browsed {
                browsed: Some(wire_files::browsed::Browsed::Directory(entry(itself))),
            }))
            .await;
        let cut = self.1.with_file_name(CUT_LISTING).exists();
        let huge = self.1.with_file_name(HUGE_ENTRY).exists();
        let more = self.1.with_file_name(MORE_THAN_ASKED).exists();
        tokio::spawn(async move {
            let mut given = 0usize;
            while let Ok(Some(wire_files::BrowseRequest {
                request: Some(wire_files::browse_request::Request::Page(page)),
            })) = asked.message().await
            {
                let most = usize::try_from(page.most).unwrap_or(usize::MAX);
                let answer = match listed.page(most).await {
                    _ if cut && given >= LISTED_BEFORE_THE_CUT => {
                        Err(Status::unavailable("the machine's vmm cannot be reached"))
                    }
                    Ok(found) => {
                        let mut entries: Vec<_> = found.into_iter().map(entry).collect();
                        if cut {
                            entries.truncate(LISTED_BEFORE_THE_CUT - given);
                        }
                        if huge && given == 0 {
                            entries.insert(
                                0,
                                wire_files::Entry {
                                    name: vec![b'n'; 64 << 10],
                                    ..wire_files::Entry::default()
                                },
                            );
                            entries.truncate(most);
                        }
                        if more && let Some(last) = entries.last().cloned() {
                            entries.push(last);
                        }
                        given += entries.len();
                        Ok(wire_files::Browsed {
                            browsed: Some(wire_files::browsed::Browsed::Page(wire_files::Page {
                                entries,
                            })),
                        })
                    }
                    Err(failed) => Err(file_status(failed)),
                };
                let failed = answer.is_err();
                if answers.send(answer).await.is_err() || failed {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(answered))))
    }

    async fn mkdir(
        &self,
        request: Request<wire_files::MkdirRequest>,
    ) -> Result<Response<wire_files::Entry>, Status> {
        let request = request.into_inner();
        self.0
            .mkdir(request.path, request.mode)
            .await
            .map(|made| Response::new(entry(made)))
            .map_err(file_status)
    }

    async fn set(
        &self,
        request: Request<wire_files::SetRequest>,
    ) -> Result<Response<wire_files::Entry>, Status> {
        let request = request.into_inner();
        let time = |at: Option<prost_types::Timestamp>| {
            at.map(|at| {
                UNIX_EPOCH
                    + std::time::Duration::new(
                        u64::try_from(at.seconds).unwrap_or(0),
                        u32::try_from(at.nanos).unwrap_or(0),
                    )
            })
        };
        let settings = virtax_ingress::gateway::inside::Settings {
            mode: request.mode,
            size: request.size,
            accessed: time(request.accessed),
            modified: time(request.modified),
            uid: request.uid,
            gid: request.gid,
        };
        self.0
            .set(request.path, settings)
            .await
            .map(|set| Response::new(entry(set)))
            .map_err(file_status)
    }

    async fn remove(
        &self,
        request: Request<wire_files::RemoveRequest>,
    ) -> Result<Response<wire_files::RemoveAnswer>, Status> {
        let request = request.into_inner();
        self.0
            .remove(request.path, request.recursive.unwrap_or(false))
            .await
            .map(|removed| Response::new(wire_files::RemoveAnswer { removed }))
            .map_err(file_status)
    }

    async fn rename(
        &self,
        request: Request<wire_files::RenameRequest>,
    ) -> Result<Response<wire_files::Entry>, Status> {
        let request = request.into_inner();
        self.0
            .rename(request.from, request.to, request.overwrite.unwrap_or(true))
            .await
            .map(|renamed| Response::new(entry(renamed)))
            .map_err(file_status)
    }

    async fn realpath(
        &self,
        request: Request<wire_files::RealpathRequest>,
    ) -> Result<Response<wire_files::RealpathAnswer>, Status> {
        self.0
            .realpath(request.into_inner().path)
            .await
            .map(|path| Response::new(wire_files::RealpathAnswer { path }))
            .map_err(file_status)
    }
}

fn no_such_user(user: String) -> Status {
    virtax_program::failure(
        tonic::Code::InvalidArgument,
        "the machine has no such user",
        "virtax.init.NoSuchUser",
        &wire::NoSuchUser { user },
    )
}
