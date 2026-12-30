//! The files inside an oci machine, as a user of the machine sees them: the same files a command run inside reads
//! and writes. Every operation is done by init in the machine.

use std::pin::Pin;
use std::time::SystemTime;

use tokio_stream::{Stream, StreamExt};
use virtax_client::api::fs as api;

use crate::Error;
use crate::client::Client;
use crate::ids::MachineId;
use crate::units::Bytes;
use crate::wire::{self, Carried};
use crate::words::words;

/// What an operation that goes on answers, one item at a time, as the cluster sends it.
type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Error>> + Send>>;

words! {
    /// What a path inside a machine is.
    EntryType, "entry type" {
        /// A regular file.
        File => "file",
        /// A directory.
        Directory => "directory",
        /// A symlink.
        Symlink => "symlink",
        /// Anything else: a device, a socket, a pipe.
        Other => "other",
    }
}

impl EntryType {
    fn from_wire(kind: api::EntryType) -> Self {
        match kind {
            api::EntryType::File => Self::File,
            api::EntryType::Directory => Self::Directory,
            api::EntryType::Symlink => Self::Symlink,
            api::EntryType::Other => Self::Other,
        }
    }
}

/// What is at a path inside a machine. Names and paths are bytes, so that any name works, also one that is not
/// valid UTF-8.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Entry {
    /// Its name in its directory.
    pub name: Vec<u8>,
    /// The path as it was given, or, in a list, the directory's path joined with the name.
    pub path: Vec<u8>,
    /// What the entry itself is: a symlink is a symlink.
    pub r#type: EntryType,
    /// What it is after following symlinks; the same as its type for anything but a symlink, and none for a symlink
    /// that leads nowhere or in a circle.
    pub target: Option<EntryType>,
    /// The size of what the entry resolves to; a symlink that leads nowhere has its own.
    pub size: Bytes,
    /// The permission bits, such as `0o644`.
    pub mode: u32,
    /// When it was last changed.
    pub modified: Option<SystemTime>,
    /// Its owner's user id.
    pub uid: u32,
    /// Its group id.
    pub gid: u32,
    /// What a symlink points to, as it is stored.
    pub symlink: Option<Vec<u8>>,
}

impl Entry {
    fn from_wire(entry: api::Entry) -> Self {
        Self {
            r#type: EntryType::from_wire(entry.r#type()),
            target: entry.target.map(|_| EntryType::from_wire(entry.target())),
            name: entry.name,
            path: entry.path,
            size: Bytes::new(entry.size),
            mode: entry.mode,
            modified: wire::time(entry.modified.as_ref()),
            uid: entry.uid,
            gid: entry.gid,
            symlink: entry.symlink,
        }
    }
}

/// One item of a file being read: [`Fs::read`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Read {
    /// The file's entry, said first.
    Entry(Entry),
    /// Bytes of the file, in order.
    Chunk(Vec<u8>),
    /// Said last: how many bytes were sent, so that a read cut short is never taken for the whole file.
    End {
        /// How many bytes were sent.
        sent: Bytes,
    },
}

impl Read {
    fn from_wire(read: api::Read) -> Option<Self> {
        Some(match read.read? {
            api::read::Read::Entry(entry) => Self::Entry(Entry::from_wire(entry)),
            api::read::Read::Bytes(bytes) => Self::Chunk(bytes),
            api::read::Read::End(end) => Self::End {
                sent: Bytes::new(end.sent),
            },
        })
    }
}

/// The files inside one oci machine: [`MachineHandle::fs`](crate::MachineHandle::fs). Every operation is done as the
/// user the machine's command runs as, unless [`Fs::user`] names another.
#[derive(Clone, Debug)]
pub struct Fs {
    client: Client,
    machine: MachineId,
    user: Option<String>,
}

impl Fs {
    pub(crate) fn new(client: Client, machine: MachineId) -> Self {
        Self {
            client,
            machine,
            user: None,
        }
    }

    /// Does every operation as this user of the machine: a name or a number, and after a colon a group, by name or
    /// by number.
    #[must_use]
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.user = Some(user.into());
        self
    }

    /// The contents of a regular file, or the part of it from `offset` and `length` bytes long (to the end of the
    /// file when not given): first its entry, then its bytes, then how many were sent.
    ///
    /// # Errors
    ///
    /// [`Invalid::NotAsGiven`](crate::Invalid::NotAsGiven) for an offset or a length past what the field holds,
    /// before anything is sent; then what the machine answers, such as
    /// [`Missing::NotFound`](crate::Missing::NotFound) or [`Conflict::NotRegular`](crate::Conflict::NotRegular),
    /// at once or in the stream.
    pub async fn read(
        &self,
        path: impl Into<Vec<u8>>,
        offset: Option<Bytes>,
        length: Option<Bytes>,
    ) -> Result<Answers<Read>, Error> {
        let request = api::ReadRequest {
            machine: self.machine.clone().into(),
            path: path.into(),
            offset: offset
                .map(|offset| wire::as_given("offset", Carried::Total(offset.whole())))
                .transpose()?,
            length: length
                .map(|length| wire::as_given("length", Carried::Total(length.whole())))
                .transpose()?,
            user: self.user.clone(),
        };
        let answers = self.client.services.fs.clone().read(request).await?;
        Ok(Box::pin(answers.into_inner().filter_map(
            |read| match read {
                Ok(read) => Read::from_wire(read).map(Ok),
                Err(status) => Some(Err(Error::from(status))),
            },
        )))
    }

    /// Replaces a file's contents with the bytes `bytes` gives, all at once, and answers the file as written.
    /// Directories missing on the way are made; a file that exists keeps its mode unless `mode` is given, and a new
    /// one gets `0o644`. With `size`, the machine refuses a write of fewer or more bytes. A write cut short leaves
    /// the file as it was. The end of `bytes` is the file's end: for an input that can fail, use
    /// [`try_write`](Self::try_write).
    ///
    /// # Errors
    ///
    /// [`Invalid::NotAsGiven`](crate::Invalid::NotAsGiven) for a size past what the field holds, before anything
    /// is sent; [`Invalid::SizeMismatch`](crate::Invalid::SizeMismatch) when other than `size` bytes arrived; and
    /// what the machine answers, such as [`Exhausted::NoSpace`](crate::Exhausted::NoSpace).
    pub async fn write<S>(
        &self,
        path: impl Into<Vec<u8>>,
        bytes: S,
        mode: Option<u32>,
        size: Option<Bytes>,
    ) -> Result<Entry, Error>
    where
        S: Stream<Item = Vec<u8>> + Send + 'static,
    {
        let start = api::WriteRequest {
            request: Some(api::write_request::Request::Start(api::WriteStart {
                machine: self.machine.clone().into(),
                path: path.into(),
                mode,
                size: size
                    .map(|size| wire::as_given("size", Carried::Total(size.whole())))
                    .transpose()?,
                user: self.user.clone(),
            })),
        };
        let chunks = crate::pieces::pieces(Box::pin(bytes), crate::pieces::cut).map(|bytes| {
            api::WriteRequest {
                request: Some(api::write_request::Request::Chunk(api::Chunk { bytes })),
            }
        });
        let written = self
            .client
            .services
            .fs
            .clone()
            .write(tokio_stream::once(start).chain(chunks))
            .await?;
        Ok(Entry::from_wire(written.into_inner()))
    }

    /// Replaces a file's contents as [`write`](Self::write) does, from an input each of whose pieces may be a
    /// failure. At the input's first failure nothing more is sent and the call is cut, never ended as if the input
    /// were whole: the machine's file is as it was, or is not there if it was not, and the answer is the input's own
    /// failure, [`WriteFailed::Input`]. A failure of the input after the machine has answered changes nothing: the
    /// file is as answered.
    ///
    /// # Errors
    ///
    /// [`WriteFailed::Input`] with the input's failure; [`WriteFailed::Write`] with what [`write`](Self::write)
    /// would have answered.
    pub async fn try_write<S, E>(
        &self,
        path: impl Into<Vec<u8>>,
        bytes: S,
        mode: Option<u32>,
        size: Option<Bytes>,
    ) -> Result<Entry, WriteFailed<E>>
    where
        S: Stream<Item = Result<Vec<u8>, E>> + Send + 'static,
        E: Send + 'static,
    {
        let (tell, told) = tokio::sync::oneshot::channel();
        let input = UntilFailed {
            bytes: Box::pin(bytes),
            tell: Some(tell),
        };
        let written = self.write(path, input, mode, size);
        tokio::pin!(written);
        tokio::select! {
            biased;
            written = &mut written => written.map_err(WriteFailed::Write),
            // The call is dropped here, unended: the machine sees it cut and keeps its file.
            Ok(failure) = told => Err(WriteFailed::Input(failure)),
        }
    }

    /// What is at the path; a symlink is answered as the symlink, with what it resolves to beside it.
    ///
    /// # Errors
    ///
    /// What the machine answers, such as [`Missing::NotFound`](crate::Missing::NotFound).
    pub async fn stat(&self, path: impl Into<Vec<u8>>) -> Result<Entry, Error> {
        let request = api::StatRequest {
            machine: self.machine.clone().into(),
            path: path.into(),
            user: self.user.clone(),
        };
        let entry = self.client.services.fs.clone().stat(request).await?;
        Ok(Entry::from_wire(entry.into_inner()))
    }

    /// The entries of a directory, one level, however many there are.
    ///
    /// # Errors
    ///
    /// What the machine answers, such as [`Conflict::NotDirectory`](crate::Conflict::NotDirectory), at once or in
    /// the stream.
    pub async fn list(&self, path: impl Into<Vec<u8>>) -> Result<Answers<Entry>, Error> {
        let request = api::ListRequest {
            machine: self.machine.clone().into(),
            path: path.into(),
            user: self.user.clone(),
        };
        let entries = self.client.services.fs.clone().list(request).await?;
        Ok(Box::pin(entries.into_inner().map(|entry| {
            entry.map(Entry::from_wire).map_err(Error::from)
        })))
    }

    /// Makes a directory and every directory missing on the way, with `mode` (`0o755` unless given); one that is
    /// there already is fine.
    ///
    /// # Errors
    ///
    /// [`Conflict::Exists`](crate::Conflict::Exists) when a file is in the way, and what else the machine answers.
    pub async fn mkdir(&self, path: impl Into<Vec<u8>>, mode: Option<u32>) -> Result<Entry, Error> {
        let request = api::MkdirRequest {
            machine: self.machine.clone().into(),
            path: path.into(),
            mode,
            user: self.user.clone(),
        };
        let entry = self.client.services.fs.clone().mkdir(request).await?;
        Ok(Entry::from_wire(entry.into_inner()))
    }

    /// Removes a file or a symlink, never what the symlink points to; an empty directory without `recursive`, and
    /// with `recursive` a directory with everything in it. Answers the path removed.
    ///
    /// # Errors
    ///
    /// [`Conflict::NotEmpty`](crate::Conflict::NotEmpty) for a directory with anything in it without `recursive`,
    /// and what else the machine answers.
    pub async fn remove(
        &self,
        path: impl Into<Vec<u8>>,
        recursive: bool,
    ) -> Result<Vec<u8>, Error> {
        let request = api::RemoveRequest {
            machine: self.machine.clone().into(),
            path: path.into(),
            recursive: Some(recursive),
            user: self.user.clone(),
        };
        let removed = self.client.services.fs.clone().remove(request).await?;
        Ok(removed.into_inner().removed)
    }

    /// Moves what is at one path to another, in one step. What is at `to` is replaced, unless `overwrite` is false.
    ///
    /// # Errors
    ///
    /// [`Conflict::Exists`](crate::Conflict::Exists) when something is at `to` and `overwrite` is false, and what
    /// else the machine answers.
    pub async fn rename(
        &self,
        from: impl Into<Vec<u8>>,
        to: impl Into<Vec<u8>>,
        overwrite: bool,
    ) -> Result<Entry, Error> {
        let request = api::RenameRequest {
            machine: self.machine.clone().into(),
            from: from.into(),
            to: to.into(),
            overwrite: Some(overwrite),
            user: self.user.clone(),
        };
        let entry = self.client.services.fs.clone().rename(request).await?;
        Ok(Entry::from_wire(entry.into_inner()))
    }

    /// The path with its symlinks followed and its `.` and `..` taken out.
    ///
    /// # Errors
    ///
    /// [`Invalid::Loop`](crate::Invalid::Loop) when symlinks lead in a circle, and what else the machine answers.
    pub async fn realpath(&self, path: impl Into<Vec<u8>>) -> Result<Vec<u8>, Error> {
        let request = api::RealpathRequest {
            machine: self.machine.clone().into(),
            path: path.into(),
            user: self.user.clone(),
        };
        let real = self.client.services.fs.clone().realpath(request).await?;
        Ok(real.into_inner().path)
    }
}

/// Why [`Fs::try_write`] did not write the file.
#[derive(Debug)]
#[non_exhaustive]
pub enum WriteFailed<E> {
    /// The input failed: the call was cut, and the machine's file is as it was.
    Input(E),
    /// What [`Fs::write`] would have answered.
    Write(Error),
}

impl<E> From<Error> for WriteFailed<E> {
    fn from(error: Error) -> Self {
        Self::Write(error)
    }
}

impl<E: std::fmt::Display> std::fmt::Display for WriteFailed<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Input(failure) => {
                write!(f, "the input failed, and nothing was written: {failure}")
            }
            Self::Write(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for WriteFailed<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Input(failure) => Some(failure),
            Self::Write(error) => Some(error),
        }
    }
}

/// The pieces of an input up to its first failure, which goes to `tell`; from then on it gives nothing and never ends,
/// so that the call it feeds is cut, not ended.
struct UntilFailed<E> {
    bytes: Pin<Box<dyn Stream<Item = Result<Vec<u8>, E>> + Send>>,
    tell: Option<tokio::sync::oneshot::Sender<E>>,
}

impl<E> Stream for UntilFailed<E> {
    type Item = Vec<u8>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Vec<u8>>> {
        use std::task::Poll;
        if self.tell.is_none() {
            return Poll::Pending;
        }
        match self.bytes.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(bytes)),
            Poll::Ready(Some(Err(failure))) => {
                if let Some(tell) = self.tell.take() {
                    let _ = tell.send(failure);
                }
                Poll::Pending
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
