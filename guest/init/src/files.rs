mod failure;
mod ops;
mod passwd;
mod served;
mod user;
mod walk;

#[cfg(test)]
mod tests;

use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming};
use virtax_init_proto::files::{
    BrowseRequest, Browsed, Entry, ListRequest, MkdirRequest, OpenRequest, Opened, PieceRead, Read,
    ReadRequest, RealpathAnswer, RealpathRequest, RemoveAnswer, RemoveRequest, RenameRequest,
    SetRequest, StatRequest, WriteRequest, browse_request, open_request, opened,
};

use failure::Failure;
use ops::{Arrived, Items};
use user::{answer, as_user};
use walk::Given;

pub use passwd::Unresolved;
pub(crate) use passwd::{from_tables, tables};
pub use served::Served;
pub use user::{Place, User};
pub(crate) use walk::in_root;

type Placing = dyn Fn() -> Result<Place, Status> + Send + Sync;

pub struct Files {
    place: Box<Placing>,
    /// How many files Open holds now: init is PID 1, and its commands,
    /// connections and files share its descriptors.
    held: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Files {
    pub fn new(place: impl Fn() -> Result<Place, Status> + Send + Sync + 'static) -> Self {
        Self {
            place: Box::new(place),
            held: std::sync::Arc::default(),
        }
    }

    pub fn server(self) -> Served {
        Served::new(self)
    }

    fn place(&self) -> Result<Place, Status> {
        (self.place)()
    }
}

/// The most bytes one piece of an opened file answers: a larger piece asked
/// is answered with this many.
const MOST_PIECE: u64 = 1 << 20;

/// The most files Open holds at once in the machine; one more is refused
/// (RESOURCE_EXHAUSTED) until one is let go.
#[cfg(not(test))]
const MOST_HELD: usize = 256;
#[cfg(test)]
const MOST_HELD: usize = 8;

/// How long an opened file whose caller asks nothing is held: then it is let
/// go, and a piece asked after fails.
#[cfg(not(test))]
const IDLE: std::time::Duration = std::time::Duration::from_secs(600);
#[cfg(test)]
const IDLE: std::time::Duration = std::time::Duration::from_millis(500);

/// One file Open holds, counted until it is let go.
struct Holding(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl Holding {
    fn take(held: &std::sync::Arc<std::sync::atomic::AtomicUsize>) -> Option<Self> {
        use std::sync::atomic::Ordering;
        held.try_update(Ordering::AcqRel, Ordering::Acquire, |now| {
            (now < MOST_HELD).then_some(now + 1)
        })
        .ok()
        .map(|_| Self(std::sync::Arc::clone(held)))
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// What a stream holds in the machine, held only while its caller takes
/// from it: counted by `holding` until it ends, and let go once nothing has
/// been taken for IDLE. One let go so ends in a failure, never as if it had
/// come to its end.
fn taken_while_asked<T: Send + 'static>(
    mut stream: BoxStream<T>,
    holding: Holding,
    what: &'static str,
) -> BoxStream<T> {
    let (answers, answered) = mpsc::channel(1);
    let (fail, failed) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _holding = holding;
        while let Some(item) = stream.next().await {
            match tokio::time::timeout(IDLE, answers.send(item)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return,
                Err(_) => {
                    tracing::debug!(
                        what,
                        "a stream whose caller took nothing for so long is let go"
                    );
                    let _ = fail.send(Status::aborted(format!(
                        "the {what} was let go: nothing was taken from it for so long"
                    )));
                    return;
                }
            }
        }
    });
    Box::pin(EndedOrFailed {
        answered: ReceiverStream::new(answered),
        failed: Some(failed),
    })
}

/// The answers of a stream, then the failure it was let go with, if any.
struct EndedOrFailed<T> {
    answered: ReceiverStream<Result<T, Status>>,
    failed: Option<tokio::sync::oneshot::Receiver<Status>>,
}

impl<T> tokio_stream::Stream for EndedOrFailed<T> {
    type Item = Result<T, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        match std::pin::Pin::new(&mut self.answered).poll_next(cx) {
            Poll::Ready(None) => {}
            other => return other,
        }
        let Some(failed) = self.failed.as_mut() else {
            return Poll::Ready(None);
        };
        match std::future::Future::poll(std::pin::Pin::new(failed), cx) {
            Poll::Ready(said) => {
                self.failed = None;
                Poll::Ready(said.ok().map(Err))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// The next message of a write, or a failure once nothing has arrived for
/// IDLE: a write whose caller sends nothing is let go, as an opened file
/// is. A slow caller is not idle while its bytes arrive.
async fn arrived_in_time(
    incoming: &mut Streaming<WriteRequest>,
) -> Result<Option<WriteRequest>, Status> {
    match tokio::time::timeout(IDLE, incoming.message()).await {
        Ok(message) => message,
        Err(_) => {
            tracing::debug!("a write whose caller sent nothing for so long is let go");
            Err(Status::aborted(
                "the write was let go: nothing arrived for so long",
            ))
        }
    }
}

pub fn not_begun() -> Status {
    Status::unavailable("the machine has not begun: its files cannot be reached yet")
}

async fn once<T: Send + 'static>(
    place: Place,
    user: Option<String>,
    work: impl FnOnce(&Place) -> Result<T, Failure> + Send + 'static,
) -> Result<Response<T>, Status> {
    answer(as_user(place, user, move |place| {
        work(place).map_err(Status::from)
    }))
    .await
    .map(Response::new)
}

async fn streamed<T: Send + 'static>(
    place: Place,
    user: Option<String>,
    work: impl FnOnce(&Place, &Items<T>) -> Result<(), Failure> + Send + 'static,
) -> Result<Response<BoxStream<T>>, Status> {
    let (items, mut taken) = mpsc::channel(8);
    let answered = as_user(place, user, move |place| {
        if let Err(refused) = work(place, &items)
            && items.blocking_send(Err(refused.into())).is_err()
        {
            tracing::debug!("a file operation failed after its caller left");
        }
        Ok(())
    });
    match taken.recv().await {
        Some(Err(status)) => Err(status),
        Some(Ok(first)) => {
            let rest = ReceiverStream::new(taken);
            Ok(Response::new(Box::pin(
                tokio_stream::once(Ok(first)).chain(rest),
            )))
        }
        None => {
            answer(answered).await?;
            Ok(Response::new(Box::pin(tokio_stream::empty())))
        }
    }
}

#[tonic::async_trait]
impl virtax_init_proto::files::files_server::Files for Files {
    async fn open(
        &self,
        request: Request<Streaming<OpenRequest>>,
    ) -> Result<Response<BoxStream<Opened>>, Status> {
        let mut asked = request.into_inner();
        let Some(OpenRequest {
            request: Some(open_request::Request::Start(start)),
        }) = asked.message().await?
        else {
            return Err(Status::invalid_argument(
                "an open begins with the path of the file it opens",
            ));
        };
        let given = Given::parse(start.path)?;
        let holding = Holding::take(&self.held).ok_or_else(|| {
            Status::resource_exhausted("too many files are held open in the machine")
        })?;
        let (file, entry) = answer(as_user(self.place()?, start.user, move |place| {
            ops::opened(place, &given).map_err(Status::from)
        }))
        .await?;
        let file = std::sync::Arc::new(file);
        let (answers, answered) = mpsc::channel(4);
        let _ = answers
            .send(Ok(Opened {
                opened: Some(opened::Opened::Entry(entry)),
            }))
            .await;
        // The file is held for as long as this goes on: it is let go when the
        // caller ends what it asks, its stream fails or is cut, or no one
        // reads the answers any more.
        tokio::spawn(async move {
            let _holding = holding;
            loop {
                let next = tokio::select! {
                    next = asked.message() => next,
                    () = answers.closed() => return,
                    () = tokio::time::sleep(IDLE) => {
                        tracing::debug!("an opened file whose caller asked nothing for so long is let go");
                        return;
                    }
                };
                let piece = match next {
                    Ok(Some(OpenRequest {
                        request: Some(open_request::Request::Piece(piece)),
                    })) => piece,
                    Ok(Some(_)) => {
                        let _ = answers
                            .send(Err(Status::invalid_argument(
                                "after its opening, an open asks for pieces only",
                            )))
                            .await;
                        return;
                    }
                    Ok(None) | Err(_) => return,
                };
                let held = std::sync::Arc::clone(&file);
                let offset = piece.offset;
                let length = usize::try_from(piece.length.min(MOST_PIECE)).unwrap_or(0);
                let read =
                    tokio::task::spawn_blocking(move || ops::piece_of(&held, offset, length)).await;
                let answer = match read {
                    Ok(Ok(bytes)) => Ok(Opened {
                        opened: Some(opened::Opened::Piece(PieceRead { offset, bytes })),
                    }),
                    Ok(Err(error)) => Err(Status::internal(format!(
                        "the opened file cannot be read: {error}"
                    ))),
                    Err(error) => Err(Status::internal(format!(
                        "the opened file cannot be read: {error}"
                    ))),
                };
                let failed = answer.is_err();
                if answers.send(answer).await.is_err() || failed {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(answered))))
    }

    async fn browse(
        &self,
        request: Request<Streaming<BrowseRequest>>,
    ) -> Result<Response<BoxStream<Browsed>>, Status> {
        let mut asked = request.into_inner();
        let Some(BrowseRequest {
            request: Some(browse_request::Request::Start(start)),
        }) = asked.message().await?
        else {
            return Err(Status::invalid_argument(
                "a browse begins with the path of the directory it lists",
            ));
        };
        let given = Given::parse(start.path)?;
        let holding = Holding::take(&self.held).ok_or_else(|| {
            Status::resource_exhausted("too many files are held open in the machine")
        })?;
        // The directory is read on a thread of the user's own, a page each
        // time one is asked, and held between: counted, and let go when the
        // caller ends what it asks, no one reads the answers any more, or
        // nothing is asked or taken for so long.
        let (ask, asks) = mpsc::channel(1);
        let (paging, mut paged) = mpsc::channel(2);
        // Only the thread holds a sender while the first answer is awaited: a
        // thread whose work never ran (a user the machine lacks) closes the
        // pages, and its refusal is said.
        let done = as_user(self.place()?, start.user, move |place| {
            let mut asks = asks;
            if let Err(refused) = ops::browse(place, &given, &mut asks, &paging) {
                let _ = paging.blocking_send(Err(refused.into()));
            }
            Ok(())
        });
        let first = match paged.recv().await {
            Some(first) => first?,
            None => {
                answer(done).await?;
                return Err(Status::internal(
                    "the directory's browse ended before it began",
                ));
            }
        };
        let (fail, failed) = tokio::sync::oneshot::channel();
        let fail = std::sync::Arc::new(std::sync::Mutex::new(Some(fail)));
        // The failure the listing ends with: the first said, of the asking's
        // and the answering's.
        let failing = move |status: Status| {
            let taken = fail
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(fail) = taken {
                let _ = fail.send(status);
            }
        };
        let let_go = || {
            tracing::debug!("a directory whose caller asked or took nothing for so long is let go");
            Status::aborted("the listing was let go: nothing was taken from it for so long")
        };
        // The pages, to the caller: one it takes nothing of for so long is let
        // go, and the thread, whose next page then has nowhere to go, ends.
        let (answers, answered) = mpsc::channel(1);
        let answering = {
            let failing = failing.clone();
            async move {
                while let Some(page) = paged.recv().await {
                    match tokio::time::timeout(IDLE, answers.send(page)).await {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) => return,
                        Err(_) => {
                            failing(let_go());
                            return;
                        }
                    }
                }
            }
        };
        let relaying = async move {
            loop {
                let next = tokio::select! {
                    next = asked.message() => next,
                    () = ask.closed() => return,
                    () = tokio::time::sleep(IDLE) => {
                        failing(let_go());
                        return;
                    }
                };
                let most = match next {
                    Ok(Some(BrowseRequest {
                        request: Some(browse_request::Request::Page(page)),
                    })) => page.most,
                    Ok(Some(_)) => {
                        failing(Status::invalid_argument(
                            "after its start, a browse asks for pages only",
                        ));
                        return;
                    }
                    Ok(None) | Err(_) => return,
                };
                // A caller that asks ahead of what it reads waits here, and
                // is let go as one that asks nothing.
                tokio::select! {
                    sent = ask.send(most) => if sent.is_err() {
                        return;
                    },
                    () = tokio::time::sleep(IDLE) => {
                        failing(let_go());
                        return;
                    }
                }
            }
        };
        tokio::spawn(async move {
            let _holding = holding;
            tokio::join!(relaying, answering);
            // The thread ends once nothing more is asked of it, or what it
            // gives has nowhere to go.
            let _ = done.await;
        });
        let rest = EndedOrFailed {
            answered: ReceiverStream::new(answered),
            failed: Some(failed),
        };
        Ok(Response::new(Box::pin(
            tokio_stream::once(Ok(first)).chain(rest),
        )))
    }

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<Read>>, Status> {
        let ReadRequest {
            path,
            offset,
            length,
            user,
        } = request.into_inner();
        let given = Given::parse(path)?;
        let offset = offset.unwrap_or(0);
        // A file being read is held open in the machine as an opened file
        // is: counted with them, and let go when no one takes from it.
        let holding = Holding::take(&self.held).ok_or_else(|| {
            Status::resource_exhausted("too many files are held open in the machine")
        })?;
        let read = streamed(self.place()?, user, move |place, items| {
            ops::read(place, &given, offset, length, items)
        })
        .await?;
        Ok(Response::new(taken_while_asked(
            read.into_inner(),
            holding,
            "read",
        )))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<Entry>, Status> {
        let mut incoming = request.into_inner();
        // A file being written is held in the machine as an opened file is:
        // counted with them while the write lasts, and let go, written
        // nowhere, when nothing arrives for so long.
        let _holding = Holding::take(&self.held).ok_or_else(|| {
            Status::resource_exhausted("too many files are held open in the machine")
        })?;
        let WriteRequest {
            path,
            mode,
            size,
            bytes,
            user,
            new,
        } = arrived_in_time(&mut incoming)
            .await?
            .ok_or(Failure::BadPath)?;
        let given = Given::parse(path)?;
        let place = self.place()?;
        let (arrivals, arrived) = mpsc::channel(8);
        let answered = as_user(place, user, move |place| {
            ops::write(place, &given, mode, size, new.unwrap_or(false), arrived)
        });
        let mut next = bytes.map(|chunk| {
            Ok(Some(WriteRequest {
                bytes: Some(chunk),
                ..WriteRequest::default()
            }))
        });
        loop {
            let message = match next.take() {
                Some(message) => message,
                None => tokio::select! {
                    message = arrived_in_time(&mut incoming) => message,
                    () = arrivals.closed() => break,
                },
            };
            let arrival = match message {
                Ok(Some(WriteRequest {
                    bytes: Some(chunk), ..
                })) => Arrived::Bytes(chunk.bytes),
                Ok(Some(WriteRequest { bytes: None, .. })) => continue,
                Ok(None) => Arrived::End,
                Err(status) => Arrived::Cut(status),
            };
            let last = !matches!(arrival, Arrived::Bytes(_));
            if arrivals.send(arrival).await.is_err() || last {
                break;
            }
        }
        drop(arrivals);
        answer(answered).await.map(Response::new)
    }

    async fn stat(&self, request: Request<StatRequest>) -> Result<Response<Entry>, Status> {
        let StatRequest { path, user } = request.into_inner();
        let given = Given::parse(path)?;
        once(self.place()?, user, move |place| ops::stat(place, &given)).await
    }

    async fn list(
        &self,
        request: Request<ListRequest>,
    ) -> Result<Response<BoxStream<Entry>>, Status> {
        let ListRequest { path, user } = request.into_inner();
        let given = Given::parse(path)?;
        // A directory being listed is held open in the machine as an opened
        // file is: counted with them, and let go when no one takes from it.
        let holding = Holding::take(&self.held).ok_or_else(|| {
            Status::resource_exhausted("too many files are held open in the machine")
        })?;
        let listed = streamed(self.place()?, user, move |place, items| {
            ops::list(place, &given, items)
        })
        .await?;
        Ok(Response::new(taken_while_asked(
            listed.into_inner(),
            holding,
            "listing",
        )))
    }

    async fn mkdir(&self, request: Request<MkdirRequest>) -> Result<Response<Entry>, Status> {
        let MkdirRequest { path, mode, user } = request.into_inner();
        let given = Given::parse(path)?;
        once(self.place()?, user, move |place| {
            ops::mkdir(place, &given, mode)
        })
        .await
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<Entry>, Status> {
        let SetRequest {
            path,
            mode,
            size,
            accessed,
            modified,
            uid,
            gid,
            user,
        } = request.into_inner();
        let given = Given::parse(path)?;
        let time = |at: Option<prost_types::Timestamp>| -> Result<Option<libc::timespec>, Status> {
            at.map(|at| {
                let nanos = libc::c_long::from(at.nanos);
                if !(0..1_000_000_000).contains(&nanos) {
                    return Err(Status::invalid_argument(
                        "a time's nanoseconds are out of range",
                    ));
                }
                Ok(libc::timespec {
                    tv_sec: at.seconds,
                    tv_nsec: nanos,
                })
            })
            .transpose()
        };
        let settings = ops::Settings {
            mode,
            size,
            accessed: time(accessed)?,
            modified: time(modified)?,
            uid,
            gid,
        };
        once(self.place()?, user, move |place| {
            ops::set(place, &given, settings)
        })
        .await
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveAnswer>, Status> {
        let RemoveRequest {
            path,
            recursive,
            user,
        } = request.into_inner();
        let given = Given::parse(path)?;
        let recursive = recursive.unwrap_or(false);
        once(self.place()?, user, move |place| {
            ops::remove(place, &given, recursive).map(|removed| RemoveAnswer { removed })
        })
        .await
    }

    async fn rename(&self, request: Request<RenameRequest>) -> Result<Response<Entry>, Status> {
        let RenameRequest {
            from,
            to,
            overwrite,
            user,
        } = request.into_inner();
        let from = Given::parse(from)?;
        let to = Given::parse(to)?;
        let overwrite = overwrite.unwrap_or(true);
        once(self.place()?, user, move |place| {
            ops::rename(place, &from, &to, overwrite)
        })
        .await
    }

    async fn realpath(
        &self,
        request: Request<RealpathRequest>,
    ) -> Result<Response<RealpathAnswer>, Status> {
        let RealpathRequest { path, user } = request.into_inner();
        let given = Given::parse(path)?;
        once(self.place()?, user, move |place| {
            ops::realpath(place, &given).map(|path| RealpathAnswer { path })
        })
        .await
    }
}
