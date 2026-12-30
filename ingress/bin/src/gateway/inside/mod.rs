mod fake;
#[cfg(test)]
mod fake_tests;
pub mod reach;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use virtax_cluster::proof::NodeProof;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use virtax_machine::MachineId;

use crate::state::Learned;

pub use fake::Fake;
pub use reach::Reach;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size {
    pub columns: u32,
    pub rows: u32,
}

#[derive(Debug, Clone, Default)]
pub struct Exec {
    pub command: Vec<String>,
    pub cwd: Option<String>,
    pub env: BTreeMap<String, String>,
    pub user: Option<String>,
    pub terminal: Option<Size>,
    pub timeout: Option<Duration>,
    pub keep: bool,
    /// The name it is joined again by, once the call that started it broke.
    pub name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Int,
    Term,
    Kill,
    Hup,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Typed {
    Chunk(Bytes),
    Resize(Size),
    Signal(Signal),
    End,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Exited {
    Code(i32),
    Signal(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// What a command writes, ending with how it ended; or, said last to the
/// caller a join took it from, that it was taken; or that the call to the
/// machine's worker broke before either, and the command can be joined
/// again.
pub enum Written {
    Output(Bytes),
    Errors(Bytes),
    Exited(Exited),
    Taken,
    Unavailable,
    /// The first thing said to a join: how many bytes of what was typed the
    /// command has read.
    Joined(u64),
    /// So many bytes of what the command wrote, after what the joiner had,
    /// are no longer kept.
    Missed(u64),
}

/// What a caller is told when the worker its machine is on stops answering,
/// in the words the control API has for it.
pub const WORKER_DOES_NOT_ANSWER: &str =
    "the machine's worker, or init in the machine, does not answer";

/// A user no machine has: a name with a control character in it.
pub const PROBE_USER: &str = "\u{1}virtax-probe";

/// A place where nothing can listen: nothing can be made in /proc.
pub const PROBE_PLACE: &str = "/proc/self/virtax-probe-nothing-listens";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    Port { port: u16, address: Option<String> },
    Socket(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConnectionId(pub String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arrived {
    pub connection: ConnectionId,
    pub from: Option<String>,
}

pub trait Pipe: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Pipe for T {}

pub type Connection = Box<dyn Pipe>;

#[derive(Debug, Clone, thiserror::Error)]
#[error("{0}")]
pub struct Unreachable(pub String);

#[derive(Debug, Clone, thiserror::Error)]
pub enum ExecFailed {
    #[error("the machine has no such user: {0}")]
    NoSuchUser(String),
    #[error(transparent)]
    Unreachable(#[from] Unreachable),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum JoinFailed {
    #[error("the command is no longer kept in the machine")]
    NoSuchExec(String),
    #[error("the machine's init cannot join a command again")]
    Unknown,
    #[error(transparent)]
    Unreachable(#[from] Unreachable),
}

/// What came of telling init a kept command's end was had.
#[derive(Debug, Clone)]
pub enum Forgot {
    Forgotten,
    /// The command still runs: it is left as it is.
    Runs,
    NoSuchExec,
    /// The machine's init is of a build before forget.
    Unknown,
    Unreachable(Unreachable),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum TunnelFailed {
    #[error("nothing listens there inside the machine")]
    NothingListens,
    #[error("the machine has no such user: {0}")]
    NoSuchUser(String),
    #[error(transparent)]
    Unreachable(#[from] Unreachable),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ListenFailed {
    #[error("something inside the machine listens there already")]
    InUse,
    #[error("the user may not listen there: {0}")]
    NotAllowed(String),
    #[error("the machine has no such user: {0}")]
    NoSuchUser(String),
    #[error(transparent)]
    Unreachable(#[from] Unreachable),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum AcceptFailed {
    #[error("no such connection waits to be taken: {}", .0.0)]
    NoSuchConnection(ConnectionId),
    #[error(transparent)]
    Unreachable(#[from] Unreachable),
}

pub type FilePath = Vec<u8>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryType {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: Vec<u8>,
    pub path: FilePath,
    pub kind: EntryType,
    pub target: Option<EntryType>,
    pub size: u64,
    pub mode: u32,
    pub modified: SystemTime,
    pub uid: u32,
    pub gid: u32,
    pub symlink: Option<Vec<u8>>,
}

/// The most entries one page of a listing gives.
pub const MOST_PAGE: usize = 100;

/// A directory's entries as init gives them, a page at a time, each asked
/// only when it is wanted: nothing of the directory waits on the way, only
/// in init, which holds it between pages.
pub struct Listed(Listing);

enum Listing {
    Fake(fake::Browsing),
    Reach(Box<reach::Browsing>),
    /// An init from before Browse: its List, read whole at once, as before.
    Whole(std::collections::VecDeque<Entry>),
}

impl Listed {
    /// The next page: at most `most` (and MOST_PAGE) of the entries not yet
    /// given, none twice; none once all are.
    pub async fn page(&mut self, most: usize) -> Result<Vec<Entry>, FileFailed> {
        let most = most.clamp(1, MOST_PAGE);
        match &mut self.0 {
            Listing::Fake(fake) => fake.page(most).await,
            Listing::Reach(reach) => reach.page(most).await,
            Listing::Whole(left) => Ok(left.drain(..most.min(left.len())).collect()),
        }
    }
}

/// What init says of a file asked for as new on a file system that cannot put
/// a file only where nothing is.
pub const NO_NEW_FILE: &str =
    "this file system cannot put a file only where nothing is: the new file is not written";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FileFailed {
    #[error("nothing is at this path")]
    NotFound(FilePath),
    #[error("the machine's user may not do this here")]
    Denied(FilePath),
    #[error("something is at this path already")]
    Exists(FilePath),
    #[error("this is a directory")]
    IsDirectory(FilePath),
    #[error("a part of the path is not a directory")]
    NotDirectory(FilePath),
    #[error("the directory is not empty")]
    NotEmpty(FilePath),
    #[error("only a regular file can be read or written this way")]
    NotRegular(FilePath),
    #[error("the path is in use, as a mount point is")]
    Busy(FilePath),
    #[error("the two paths are on different file systems")]
    CrossDevice(FilePath),
    #[error("the file system cannot be written")]
    ReadOnly(FilePath),
    /// A file asked for as new cannot be put only where nothing is on the
    /// file system it would be on, so it is not written.
    #[error("{NO_NEW_FILE}")]
    NoNewFile(FilePath),
    #[error("symlinks on the path lead in a circle")]
    Loop(FilePath),
    #[error("a name on the path is too long")]
    TooLong(FilePath),
    #[error("this is not a path: it is empty or has a zero byte in it")]
    BadPath,
    #[error("fewer or more bytes arrived than the write said it would send")]
    SizeMismatch { said: u64, arrived: u64 },
    #[error("the file system is full")]
    NoSpace(FilePath),
    #[error("the disk under the file system failed")]
    IoError(FilePath),
    #[error("the machine has no such user")]
    NoSuchUser(String),
    /// The machine holds as many files open for reading as it may.
    #[error("Too many open files")]
    TooManyOpen,
    /// The machine's init is of a build before `set`: the change cannot be
    /// passed on.
    #[error("the machine cannot make this change: its init is older than the gateway")]
    Unsupported,
    #[error("{0}")]
    Unreachable(String),
}

/// What a `set` changes of a file: each thing given, and nothing else.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Settings {
    pub mode: Option<u32>,
    pub size: Option<u64>,
    pub accessed: Option<std::time::SystemTime>,
    pub modified: Option<std::time::SystemTime>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
}

impl Settings {
    /// Whether it changes nothing.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl From<Unreachable> for FileFailed {
    fn from(Unreachable(reason): Unreachable) -> Self {
        Self::Unreachable(reason)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contents {
    pub entry: Entry,
    pub bytes: Bytes,
}

/// A regular file of the machine opened once to be read: the file that was at
/// its path at the opening, read at any offset in any order, whatever is
/// renamed over the path or removed from it meanwhile, until it is dropped.
pub struct Held {
    entry: Entry,
    holding: Holding,
}

enum Holding {
    Fake(Arc<std::fs::File>, FilePath),
    Reach(Box<reach::Opened>),
}

impl Held {
    /// The file as it was at its opening.
    pub fn entry(&self) -> &Entry {
        &self.entry
    }

    /// At most `length` bytes of the file from `offset`: fewer only at its
    /// end, none past it.
    pub async fn piece(&mut self, offset: u64, length: u32) -> Result<Bytes, FileFailed> {
        match &mut self.holding {
            Holding::Fake(file, path) => fake::piece(Arc::clone(file), path, offset, length).await,
            Holding::Reach(opened) => opened.piece(offset, length).await,
        }
    }
}

/// What opening a file to be read came to: held, or an init of a build
/// before `Open`, which can only be read at its path anew for each piece.
pub enum Opening {
    Held(Box<Held>),
    Unknown,
}

/// A regular file of the machine read once from its start to its end: its
/// entry, then its bytes as they come.
pub struct Streamed {
    pub entry: Entry,
    pub bytes: mpsc::Receiver<Result<Bytes, FileFailed>>,
}

#[derive(Debug, Clone)]
pub enum Backend {
    Fake(Arc<Fake>),
    Reach(Learned, NodeProof),
}

impl Backend {
    pub fn fake(root: PathBuf) -> Self {
        Self::Fake(Arc::new(Fake::new(root)))
    }

    /// A fake whose init is of a build before `Open`.
    #[cfg(test)]
    pub fn fake_without_open(root: PathBuf) -> Self {
        Self::Fake(Arc::new(Fake::new(root).without_open()))
    }

    /// A fake whose init is of a build before `set`.
    #[cfg(test)]
    pub fn fake_without_set(root: PathBuf) -> Self {
        Self::Fake(Arc::new(Fake::new(root).without_set()))
    }

    /// A fake that grows every file to `size` just before it reads it, and
    /// the fake itself, to ask what it gave.
    #[cfg(test)]
    pub fn fake_growing_to(root: PathBuf, size: u64) -> (Self, Arc<Fake>) {
        let fake = Arc::new(Fake::new(root).growing_to(size));
        (Self::Fake(Arc::clone(&fake)), fake)
    }

    pub fn init(&self, machine: &MachineId) -> Init {
        match self {
            Self::Fake(fake) => Init::Fake(Arc::clone(fake), machine.clone()),
            Self::Reach(learned, proof) => {
                Init::Reach(Reach::new(learned.clone(), proof.clone(), machine.clone()))
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum Init {
    Fake(Arc<Fake>, MachineId),
    Reach(Reach),
}

impl Init {
    pub async fn exec(
        &self,
        exec: Exec,
        typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, ExecFailed> {
        match self {
            Self::Fake(fake, machine) => fake.exec(machine, exec, typed).await,
            Self::Reach(reach) => reach.exec(exec, typed).await,
        }
    }

    /// Takes up again a kept command, its caller having had `had` bytes of
    /// what it wrote.
    pub async fn join(
        &self,
        name: &str,
        had: u64,
        typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, JoinFailed> {
        match self {
            Self::Fake(fake, machine) => fake.join(machine, name, had, typed).await,
            Self::Reach(reach) => reach.join(name, had, typed).await,
        }
    }

    /// Tells init the caller has had the end of the kept command `name`, so
    /// that init forgets it at once.
    pub async fn forget(&self, name: &str) -> Forgot {
        match self {
            Self::Fake(fake, machine) => fake.forget(machine, name),
            Self::Reach(reach) => reach.forget(name).await,
        }
    }

    /// A connection made inside the machine to `to`, as `user` when given.
    pub async fn tunnel(
        &self,
        to: Place,
        user: Option<String>,
    ) -> Result<Connection, TunnelFailed> {
        match self {
            Self::Fake(fake, _) => fake.tunnel(to, user).await,
            Self::Reach(reach) => reach.tunnel(to, user).await,
        }
    }

    /// Whether init in the machine makes a forward as a user. An init from
    /// before that ignores the user and makes it as root. It is asked with a
    /// tunnel as a user no machine has, to a place where nothing can be: an
    /// init that knows users answers that there is no such user, one that
    /// does not answers that nothing listens there.
    pub async fn knows_users(&self) -> bool {
        matches!(
            self.tunnel(
                Place::Socket(PROBE_PLACE.to_owned()),
                Some(PROBE_USER.to_owned())
            )
            .await,
            Err(TunnelFailed::NoSuchUser(_))
        )
    }

    /// Listens inside the machine at `at`, as `user` when given.
    pub async fn listen(
        &self,
        at: Place,
        user: Option<String>,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        match self {
            Self::Fake(fake, _) => fake.listen(at, user).await,
            Self::Reach(reach) => reach.listen(at, user).await,
        }
    }

    /// Listens on a socket at `path` that is `user`'s alone: init makes its
    /// directory anew for the call, and refuses when anything is there.
    pub async fn listen_for(
        &self,
        path: String,
        user: String,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        match self {
            Self::Fake(fake, _) => fake.listen_for(path).await,
            Self::Reach(reach) => reach.listen_for(path, user).await,
        }
    }

    pub async fn accept(&self, connection: ConnectionId) -> Result<Connection, AcceptFailed> {
        match self {
            Self::Fake(fake, _) => fake.accept(connection).await,
            Self::Reach(reach) => reach.accept(connection).await,
        }
    }

    pub fn files(&self, user: Option<String>) -> Files {
        Files {
            init: self.clone(),
            user,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Files {
    init: Init,
    user: Option<String>,
}

impl Files {
    pub async fn read(
        &self,
        path: FilePath,
        offset: Option<u64>,
        length: Option<u64>,
    ) -> Result<Contents, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.read(path, offset, length).await,
            Init::Reach(reach) => reach.read(self.user.as_deref(), path, offset, length).await,
        }
    }

    /// The regular file at `path` opened once, to be read at any offset
    /// until the answer is dropped.
    pub async fn open(&self, path: FilePath) -> Result<Opening, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.open(path).await,
            Init::Reach(reach) => reach.open(self.user.as_deref(), path).await,
        }
    }

    /// The regular file at `path` read once, from its start to its end.
    pub async fn stream(&self, path: FilePath) -> Result<Streamed, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.stream(path).await,
            Init::Reach(reach) => reach.stream(self.user.as_deref(), path).await,
        }
    }

    pub async fn write(
        &self,
        path: FilePath,
        mode: Option<u32>,
        size: Option<u64>,
        new: bool,
        bytes: mpsc::Receiver<Bytes>,
    ) -> Result<Entry, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.write(path, mode, size, new, bytes).await,
            Init::Reach(reach) => {
                reach
                    .write(self.user.as_deref(), path, mode, size, new, bytes)
                    .await
            }
        }
    }

    pub async fn stat(&self, path: FilePath) -> Result<Entry, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.stat(path).await,
            Init::Reach(reach) => reach.stat(self.user.as_deref(), path).await,
        }
    }

    /// The directory at `path`, listed a page at a time as each is asked.
    pub async fn listing(&self, path: FilePath) -> Result<Listed, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => Ok(Listed(Listing::Fake(fake.browse(path).await?))),
            Init::Reach(reach) => reach.listing(self.user.as_deref(), path).await,
        }
    }

    pub async fn mkdir(&self, path: FilePath, mode: Option<u32>) -> Result<Entry, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.mkdir(path, mode).await,
            Init::Reach(reach) => reach.mkdir(self.user.as_deref(), path, mode).await,
        }
    }

    /// Changes what `settings` give of what is at `path`, a symlink followed,
    /// as the session's user may; the entry as it then is.
    pub async fn set(&self, path: FilePath, settings: Settings) -> Result<Entry, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.set(path, settings).await,
            Init::Reach(reach) => reach.set(self.user.as_deref(), path, settings).await,
        }
    }

    pub async fn remove(&self, path: FilePath, recursive: bool) -> Result<FilePath, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.remove(path, recursive).await,
            Init::Reach(reach) => reach.remove(self.user.as_deref(), path, recursive).await,
        }
    }

    pub async fn rename(
        &self,
        from: FilePath,
        to: FilePath,
        overwrite: bool,
    ) -> Result<Entry, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.rename(from, to, overwrite).await,
            Init::Reach(reach) => {
                reach
                    .rename(self.user.as_deref(), from, to, overwrite)
                    .await
            }
        }
    }

    pub async fn realpath(&self, path: FilePath) -> Result<FilePath, FileFailed> {
        match &self.init {
            Init::Fake(fake, _) => fake.realpath(path).await,
            Init::Reach(reach) => reach.realpath(self.user.as_deref(), path).await,
        }
    }
}
