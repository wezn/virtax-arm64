use std::collections::HashMap;
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Component, Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::process::Child;
use tokio::sync::mpsc;

use virtax_cluster::NodeName;
use virtax_machine::MachineId;

use super::{
    AcceptFailed, Arrived, Connection, ConnectionId, Contents, Entry, EntryType, Exec, ExecFailed,
    Exited, FileFailed, FilePath, Held, Holding, JoinFailed, ListenFailed, Opening, Place, Signal,
    Size, Streamed, TunnelFailed, Typed, Unreachable, Written,
};
use crate::state::Learned;

/// The most a kept command's output held for its next join comes to.
const KEPT: usize = 1024 * 1024;

/// A file in the fake's root that makes it an init from before forwards were
/// made as a user.
pub const BEFORE_USERS: &str = ".before-users";

const NEW_FILE_MODE: u32 = 0o644;
const NEW_DIRECTORY_MODE: u32 = 0o755;
const PERMISSION_BITS: u32 = 0o7777;
const CHUNK: usize = 32 * 1024;

#[derive(Debug)]
pub struct Fake {
    root: PathBuf,
    waiting: Mutex<HashMap<ConnectionId, Waiting>>,
    made: AtomicU64,
    kept: Mutex<HashMap<String, Kept>>,
    /// Whether its init knows `Open`, as one from before it does not.
    opens: bool,
    /// Whether its init knows `set`, as one from before it does not.
    sets: bool,
    /// The size a file read is grown to just before it is read, as a
    /// program in the machine might write it between a stat and a read.
    grows: Option<u64>,
    /// The most bytes one read has given.
    largest_read: AtomicU64,
}

/// A command started with keep and a name: what it wrote while nobody had
/// it, who has it now, and how it ended if it did while nobody had it.
#[derive(Debug)]
struct Kept {
    machine: MachineId,
    input: mpsc::Sender<Typed>,
    /// How many bytes of what was typed went to the command's input.
    read: std::sync::Arc<std::sync::atomic::AtomicU64>,
    held: Vec<Written>,
    /// Where in all the command wrote what is held begins, and how much it
    /// wrote.
    held_from: u64,
    wrote: u64,
    holder: Option<Holder>,
    ended: Option<Exited>,
}

#[derive(Debug)]
struct Holder {
    written: mpsc::Sender<Written>,
    typing: tokio::task::AbortHandle,
}

impl Kept {
    fn hold(&mut self, said: Written) {
        if self.held.is_empty() {
            self.held_from = self.wrote - written_len(&said) as u64;
        }
        self.held.push(said);
        let mut size: usize = self.held.iter().map(written_len).sum();
        while size > KEPT && !self.held.is_empty() {
            let gone = written_len(&self.held.remove(0));
            size -= gone;
            self.held_from += gone as u64;
        }
    }

    fn let_go(&mut self) {
        if let Some(holder) = self.holder.take() {
            holder.typing.abort();
        }
    }
}

fn written_len(said: &Written) -> usize {
    match said {
        Written::Output(bytes) | Written::Errors(bytes) => bytes.len(),
        Written::Exited(_)
        | Written::Taken
        | Written::Unavailable
        | Written::Joined(_)
        | Written::Missed(_) => 0,
    }
}

fn typing_into(
    mut typed: mpsc::Receiver<Typed>,
    input: mpsc::Sender<Typed>,
    read: std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        while let Some(said) = typed.recv().await {
            let Ok(permit) = input.reserve().await else {
                return;
            };
            if let Typed::Chunk(bytes) = &said {
                read.fetch_add(bytes.len() as u64, std::sync::atomic::Ordering::SeqCst);
            }
            permit.send(said);
        }
    })
    .abort_handle()
}

enum Waiting {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl std::fmt::Debug for Waiting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tcp(_) => f.write_str("Tcp"),
            Self::Unix(_) => f.write_str("Unix"),
        }
    }
}

impl Fake {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            waiting: Mutex::new(HashMap::new()),
            made: AtomicU64::new(0),
            kept: Mutex::new(HashMap::new()),
            opens: true,
            sets: true,
            grows: None,
            largest_read: AtomicU64::new(0),
        }
    }

    /// The fake with every file grown to `size` just before it is read.
    #[cfg(test)]
    pub fn growing_to(mut self, size: u64) -> Self {
        self.grows = Some(size);
        self
    }

    /// The most bytes one read has given.
    #[cfg(test)]
    pub fn largest_read(&self) -> u64 {
        self.largest_read.load(Ordering::Acquire)
    }

    /// The fake as an init of a build before `Open`.
    #[cfg(test)]
    pub fn without_open(mut self) -> Self {
        self.opens = false;
        self
    }

    /// The regular file at `path`, its entry and the file opened.
    async fn regular(&self, path: &FilePath) -> Result<(Entry, std::fs::File), FileFailed> {
        let place = self.place(path)?;
        let file = std::fs::File::open(&place).map_err(|error| failure(path, error))?;
        let entry = self.entry(path, &place).await?;
        match entry.target {
            Some(EntryType::File) => Ok((entry, file)),
            Some(EntryType::Directory) => Err(FileFailed::IsDirectory(path.clone())),
            _ => Err(FileFailed::NotRegular(path.clone())),
        }
    }

    pub async fn open(&self, path: FilePath) -> Result<Opening, FileFailed> {
        if !self.opens {
            return Ok(Opening::Unknown);
        }
        let (entry, file) = self.regular(&path).await?;
        Ok(Opening::Held(Box::new(Held {
            entry,
            holding: Holding::Fake(Arc::new(file), path),
        })))
    }

    pub async fn stream(&self, path: FilePath) -> Result<Streamed, FileFailed> {
        let (entry, file) = self.regular(&path).await?;
        let (send, bytes) = mpsc::channel(4);
        tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut file = file;
            let mut buffer = vec![0u8; CHUNK];
            loop {
                let said = match file.read(&mut buffer) {
                    Ok(0) => return,
                    Ok(count) => Ok(Bytes::copy_from_slice(&buffer[..count])),
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(error) => Err(failure(&path, error)),
                };
                let failed = said.is_err();
                if send.blocking_send(said).is_err() || failed {
                    return;
                }
            }
        });
        Ok(Streamed { entry, bytes })
    }

    /// Follows the machines' workers in this node's view: when a machine
    /// is on another worker, the calls that had its kept commands break, as
    /// the vmm a moved machine leaves takes its calls with it; the commands
    /// run on, to be joined again.
    pub fn following(self: &std::sync::Arc<Self>, mut learned: Learned) {
        let fake = std::sync::Arc::clone(self);
        tokio::spawn(async move {
            let mut on: HashMap<MachineId, Option<NodeName>> = HashMap::new();
            loop {
                let now: HashMap<MachineId, Option<NodeName>> = learned
                    .borrow_and_update()
                    .machines
                    .iter()
                    .map(|machine| (machine.id.clone(), machine.on.clone()))
                    .collect();
                let moved: Vec<&MachineId> = now
                    .iter()
                    .filter(|(machine, worker)| on.get(*machine).is_some_and(|was| was != *worker))
                    .map(|(machine, _)| machine)
                    .collect();
                if !moved.is_empty() {
                    let mut kept = fake
                        .kept
                        .lock()
                        .expect("the kept commands are not poisoned");
                    for command in kept
                        .values_mut()
                        .filter(|command| moved.contains(&&command.machine))
                    {
                        command.let_go();
                    }
                }
                on = now;
                if learned.changed().await.is_err() {
                    return;
                }
            }
        });
    }

    /// Forgets a kept command that ended, as init does: one that still runs
    /// is left as it is.
    pub fn forget(&self, machine: &MachineId, name: &str) -> super::Forgot {
        let mut kept = self
            .kept
            .lock()
            .expect("the kept commands are not poisoned");
        match kept.get(name).filter(|command| &command.machine == machine) {
            None => super::Forgot::NoSuchExec,
            Some(command) if command.ended.is_none() => super::Forgot::Runs,
            Some(_) => {
                kept.remove(name);
                super::Forgot::Forgotten
            }
        }
    }

    /// Takes up again a kept command: what it wrote meanwhile, then what it
    /// writes; whoever had it is told it was taken.
    pub async fn join(
        &self,
        machine: &MachineId,
        name: &str,
        had: u64,
        typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, JoinFailed> {
        let mut kept = self
            .kept
            .lock()
            .expect("the kept commands are not poisoned");
        let Some(command) = kept
            .get_mut(name)
            .filter(|command| &command.machine == machine)
        else {
            return Err(JoinFailed::NoSuchExec(name.to_owned()));
        };
        // As init's: room for what it gives at once, and as many again as a
        // caller that reads keeps up with.
        let (written, out) = mpsc::channel(command.held.len() + 66);
        if let Some(before) = command.holder.take() {
            before.typing.abort();
            let _ = before.written.try_send(Written::Taken);
        }
        let read = command.read.load(std::sync::atomic::Ordering::SeqCst);
        let _ = written.try_send(Written::Joined(read));
        let from = if command.held.is_empty() {
            command.wrote
        } else {
            command.held_from
        };
        if had < from {
            let _ = written.try_send(Written::Missed(from - had));
        }
        for said in command.held.drain(..) {
            let _ = written.try_send(said);
        }
        if let Some(ended) = command.ended.take() {
            let _ = written.try_send(Written::Exited(ended));
            kept.remove(name);
            return Ok(out);
        }
        command.holder = Some(Holder {
            written,
            typing: typing_into(typed, command.input.clone(), command.read.clone()),
        });
        Ok(out)
    }

    /// Keeps a named command's output for whoever has it, or for its next
    /// join while nobody has it.
    fn keeping(self: &std::sync::Arc<Self>, name: String, mut said: mpsc::Receiver<Written>) {
        let fake = std::sync::Arc::clone(self);
        tokio::spawn(async move {
            while let Some(written) = said.recv().await {
                {
                    let mut kept = fake
                        .kept
                        .lock()
                        .expect("the kept commands are not poisoned");
                    let Some(command) = kept.get_mut(&name) else {
                        return;
                    };
                    command.wrote += written_len(&written) as u64;
                }
                // Handed to whoever has the command as init does, waiting
                // while they read.
                loop {
                    let to = {
                        let mut kept = fake
                            .kept
                            .lock()
                            .expect("the kept commands are not poisoned");
                        let Some(command) = kept.get_mut(&name) else {
                            return;
                        };
                        match &command.holder {
                            Some(holder) => holder.written.clone(),
                            None => {
                                match written {
                                    Written::Exited(exited) => command.ended = Some(exited),
                                    other => command.hold(other),
                                }
                                break;
                            }
                        }
                    };
                    let sent = to.send(written.clone()).await.is_ok();
                    let mut kept = fake
                        .kept
                        .lock()
                        .expect("the kept commands are not poisoned");
                    let Some(command) = kept.get_mut(&name) else {
                        return;
                    };
                    if sent {
                        if matches!(written, Written::Exited(_)) {
                            kept.remove(&name);
                            return;
                        }
                        break;
                    }
                    if command
                        .holder
                        .as_ref()
                        .is_some_and(|holder| holder.written.same_channel(&to))
                    {
                        command.let_go();
                    }
                }
            }
        });
    }

    pub async fn exec(
        self: &std::sync::Arc<Self>,
        machine: &MachineId,
        exec: Exec,
        typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, ExecFailed> {
        let Some(name) = exec.name.clone().filter(|_| exec.keep) else {
            return self.run(exec, typed);
        };
        if self
            .kept
            .lock()
            .expect("the kept commands are not poisoned")
            .contains_key(&name)
        {
            return Err(Unreachable(format!("a command named {name} runs already")).into());
        }
        let (input, inside) = mpsc::channel(64);
        let said = self.run(exec, inside)?;
        let (written, out) = mpsc::channel(4096);
        let read = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        self.kept
            .lock()
            .expect("the kept commands are not poisoned")
            .insert(
                name.clone(),
                Kept {
                    machine: machine.clone(),
                    input: input.clone(),
                    read: read.clone(),
                    held: Vec::new(),
                    held_from: 0,
                    wrote: 0,
                    holder: Some(Holder {
                        written,
                        typing: typing_into(typed, input, read),
                    }),
                    ended: None,
                },
            );
        self.keeping(name, said);
        Ok(out)
    }

    fn run(
        &self,
        exec: Exec,
        typed: mpsc::Receiver<Typed>,
    ) -> Result<mpsc::Receiver<Written>, ExecFailed> {
        let Some((program, args)) = exec.command.split_first() else {
            return Err(Unreachable("an empty command".to_owned()).into());
        };
        let cwd = exec
            .cwd
            .as_deref()
            .map_or_else(|| self.root.clone(), PathBuf::from);
        let mut env = exec.env.clone();
        if let Some(user) = &exec.user {
            env.entry("USER".to_owned()).or_insert_with(|| user.clone());
            env.entry("LOGNAME".to_owned())
                .or_insert_with(|| user.clone());
        }
        let (written, out) = mpsc::channel(64);
        match exec.terminal {
            Some(size) => {
                let (pty, pts) = pty_process::open().map_err(unreachable)?;
                pty.resize(pty_size(size)).map_err(unreachable)?;
                let child = pty_process::Command::new(program)
                    .args(args)
                    .envs(env)
                    .current_dir(cwd)
                    .kill_on_drop(true)
                    .spawn(pts)
                    .map_err(unreachable)?;
                tokio::spawn(run_on_terminal(child, pty, typed, written, exec.timeout));
            }
            None => {
                let child = tokio::process::Command::new(program)
                    .args(args)
                    .envs(env)
                    .current_dir(cwd)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .map_err(unreachable)?;
                tokio::spawn(run_on_pipes(child, typed, written, exec.timeout));
            }
        }
        Ok(out)
    }

    /// Whether this fake stands for an init from before forwards were made
    /// as a user: one that ignores the user. Its root says so with a file.
    fn before_users(&self) -> bool {
        self.root.join(BEFORE_USERS).exists()
    }

    /// The fake cannot be another user: a user it is asked to be is taken at
    /// its word unless no machine could have it (a name with a control
    /// character), and what it does it does as itself.
    fn known(&self, user: Option<&str>) -> Result<(), String> {
        match user {
            Some(user) if !self.before_users() && user.chars().any(char::is_control) => {
                Err(user.to_owned())
            }
            _ => Ok(()),
        }
    }

    pub async fn tunnel(
        &self,
        to: Place,
        user: Option<String>,
    ) -> Result<Connection, TunnelFailed> {
        self.known(user.as_deref())
            .map_err(TunnelFailed::NoSuchUser)?;
        let made: std::io::Result<Connection> = match to {
            Place::Port { port, address } => {
                let host = address.unwrap_or_else(|| "127.0.0.1".to_owned());
                TcpStream::connect((host.as_str(), port))
                    .await
                    .map(|stream| Box::new(stream) as Connection)
            }
            Place::Socket(path) => UnixStream::connect(path)
                .await
                .map(|stream| Box::new(stream) as Connection),
        };
        made.map_err(|error| match error.kind() {
            ErrorKind::ConnectionRefused | ErrorKind::NotFound => TunnelFailed::NothingListens,
            _ => TunnelFailed::Unreachable(Unreachable(error.to_string())),
        })
    }

    pub async fn listen(
        self: &std::sync::Arc<Self>,
        at: Place,
        user: Option<String>,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        self.known(user.as_deref())
            .map_err(ListenFailed::NoSuchUser)?;
        let in_use = |error: std::io::Error| match error.kind() {
            ErrorKind::AddrInUse => ListenFailed::InUse,
            _ => ListenFailed::Unreachable(Unreachable(error.to_string())),
        };
        let (arrived, out) = mpsc::channel(16);
        match at {
            Place::Port { port, address } => {
                let host = address.unwrap_or_else(|| "127.0.0.1".to_owned());
                let listener = TcpListener::bind((host.as_str(), port))
                    .await
                    .map_err(in_use)?;
                tokio::spawn(std::sync::Arc::clone(self).listen_tcp(listener, arrived));
            }
            Place::Socket(path) => {
                let listener = UnixListener::bind(&path).map_err(in_use)?;
                tokio::spawn(std::sync::Arc::clone(self).listen_unix(listener, path, arrived));
            }
        }
        Ok(out)
    }

    /// As init does for a socket that is a user's alone: its directory is
    /// made anew (0700), refused when anything is there, and goes with it.
    pub async fn listen_for(
        self: &std::sync::Arc<Self>,
        path: String,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        if self.before_users() {
            return self.listen_ignoring_the_user(path).await;
        }
        let directory = std::path::Path::new(&path)
            .parent()
            .map(std::path::Path::to_path_buf)
            .ok_or_else(|| {
                ListenFailed::Unreachable(Unreachable("a socket needs a directory".to_owned()))
            })?;
        std::os::unix::fs::DirBuilderExt::mode(&mut std::fs::DirBuilder::new(), 0o700)
            .create(&directory)
            .map_err(|error| match error.kind() {
                ErrorKind::AlreadyExists => ListenFailed::InUse,
                _ => ListenFailed::Unreachable(Unreachable(error.to_string())),
            })?;
        let listener = UnixListener::bind(&path).map_err(|error| {
            let _ = std::fs::remove_dir(&directory);
            ListenFailed::Unreachable(Unreachable(error.to_string()))
        })?;
        let (arrived, out) = mpsc::channel(16);
        let fake = std::sync::Arc::clone(self);
        tokio::spawn(async move {
            fake.listen_unix(listener, path, arrived).await;
            if let Err(error) = tokio::fs::remove_dir(&directory).await {
                tracing::debug!(%error, "the socket's directory was not removed");
            }
        });
        Ok(out)
    }

    /// As an init from before sockets were made for a user does with one: the
    /// user is not heard, and the socket is made at its path as given, which
    /// fails where its directory does not exist.
    async fn listen_ignoring_the_user(
        self: &std::sync::Arc<Self>,
        path: String,
    ) -> Result<mpsc::Receiver<Arrived>, ListenFailed> {
        let listener = UnixListener::bind(&path)
            .map_err(|error| ListenFailed::Unreachable(Unreachable(error.to_string())))?;
        let (arrived, out) = mpsc::channel(16);
        tokio::spawn(std::sync::Arc::clone(self).listen_unix(listener, path, arrived));
        Ok(out)
    }

    async fn listen_tcp(
        self: std::sync::Arc<Self>,
        listener: TcpListener,
        arrived: mpsc::Sender<Arrived>,
    ) {
        loop {
            let accepted = tokio::select! {
                () = arrived.closed() => return,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, from)) = accepted else {
                continue;
            };
            let connection = self.keep(Waiting::Tcp(stream));
            let said = Arrived {
                connection,
                from: Some(from.to_string()),
            };
            if arrived.send(said).await.is_err() {
                return;
            }
        }
    }

    async fn listen_unix(
        self: std::sync::Arc<Self>,
        listener: UnixListener,
        path: String,
        arrived: mpsc::Sender<Arrived>,
    ) {
        loop {
            let accepted = tokio::select! {
                () = arrived.closed() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, _)) = accepted else {
                continue;
            };
            let connection = self.keep(Waiting::Unix(stream));
            if arrived
                .send(Arrived {
                    connection,
                    from: None,
                })
                .await
                .is_err()
            {
                break;
            }
        }
        if let Err(error) = tokio::fs::remove_file(&path).await {
            tracing::debug!(%error, path, "the socket was not removed");
        }
    }

    fn keep(&self, waiting: Waiting) -> ConnectionId {
        let id = ConnectionId(self.made.fetch_add(1, Ordering::Relaxed).to_string());
        self.waiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.clone(), waiting);
        id
    }

    pub async fn accept(&self, connection: ConnectionId) -> Result<Connection, AcceptFailed> {
        let waiting = self
            .waiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&connection);
        match waiting {
            Some(Waiting::Tcp(stream)) => Ok(Box::new(stream)),
            Some(Waiting::Unix(stream)) => Ok(Box::new(stream)),
            None => Err(AcceptFailed::NoSuchConnection(connection)),
        }
    }

    fn place(&self, path: &[u8]) -> Result<PathBuf, FileFailed> {
        if path.is_empty() || path.contains(&0) {
            return Err(FileFailed::BadPath);
        }
        Ok(self.root.join(normal(path)))
    }

    pub async fn read(
        &self,
        path: FilePath,
        offset: Option<u64>,
        length: Option<u64>,
    ) -> Result<Contents, FileFailed> {
        let place = self.place(&path)?;
        let entry = self.entry(&path, &place).await?;
        match entry.target {
            Some(EntryType::File) => {}
            Some(EntryType::Directory) => return Err(FileFailed::IsDirectory(path)),
            _ => return Err(FileFailed::NotRegular(path)),
        }
        let failed = |error| failure(&path, error);
        if let Some(size) = self.grows {
            let grown = std::fs::OpenOptions::new()
                .write(true)
                .open(&place)
                .map_err(failed)?;
            if grown.metadata().map_err(failed)?.len() < size {
                grown.set_len(size).map_err(failed)?;
            }
        }
        let mut file = tokio::fs::File::open(&place).await.map_err(failed)?;
        let start = offset.unwrap_or(0);
        file.seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(failed)?;
        let most = length.unwrap_or(u64::MAX);
        let mut bytes = Vec::new();
        file.take(most)
            .read_to_end(&mut bytes)
            .await
            .map_err(failed)?;
        self.largest_read.fetch_max(
            u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            Ordering::AcqRel,
        );
        Ok(Contents {
            entry,
            bytes: bytes.into(),
        })
    }

    pub async fn write(
        &self,
        path: FilePath,
        mode: Option<u32>,
        size: Option<u64>,
        new: bool,
        mut bytes: mpsc::Receiver<Bytes>,
    ) -> Result<Entry, FileFailed> {
        let place = self.place(&path)?;
        let failed = |error| failure(&path, error);
        // A new file's own name as given, as init looks at it: a link
        // there, dangling or not, is something at the path.
        if new && tokio::fs::symlink_metadata(&place).await.is_ok() {
            return Err(FileFailed::Exists(path));
        }
        let place = match (new, tokio::fs::canonicalize(&place).await) {
            (false, Ok(resolved)) => resolved,
            (true, _) | (false, Err(_)) => place,
        };
        let had = match tokio::fs::metadata(&place).await {
            Ok(metadata) if metadata.is_dir() => return Err(FileFailed::IsDirectory(path)),
            Ok(metadata) if !metadata.is_file() => return Err(FileFailed::NotRegular(path)),
            Ok(metadata) => Some(metadata.mode() & PERMISSION_BITS),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(failed(error)),
        };
        if new && had.is_some() {
            return Err(FileFailed::Exists(path));
        }
        let parent = place.parent().unwrap_or(&self.root).to_path_buf();
        tokio::fs::create_dir_all(&parent).await.map_err(failed)?;
        let name = place.file_name().unwrap_or_else(|| OsStr::new("file"));
        let mut temporary_name = OsStr::new(".").to_os_string();
        temporary_name.push(name);
        temporary_name.push(format!(
            ".{}.writing",
            self.made.fetch_add(1, Ordering::Relaxed)
        ));
        let temporary = parent.join(temporary_name);
        let written = async {
            let mut file = tokio::fs::File::create(&temporary).await?;
            let mut arrived = 0u64;
            while let Some(chunk) = bytes.recv().await {
                arrived += chunk.len() as u64;
                file.write_all(&chunk).await?;
            }
            file.flush().await?;
            let bits = mode.or(had).unwrap_or(NEW_FILE_MODE);
            tokio::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(bits)).await?;
            Ok::<u64, std::io::Error>(arrived)
        }
        .await;
        let arrived = match written {
            Ok(arrived) => arrived,
            Err(error) => {
                let _ = tokio::fs::remove_file(&temporary).await;
                return Err(failed(error));
            }
        };
        if let Some(said) = size
            && said != arrived
        {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(FileFailed::SizeMismatch { said, arrived });
        }
        // A new file only where nothing is, as init's rename asks the
        // kernel: a link is refused where something came meanwhile.
        match new {
            true => {
                let linked = tokio::fs::hard_link(&temporary, &place).await;
                let _ = tokio::fs::remove_file(&temporary).await;
                linked.map_err(failed)?;
            }
            false => tokio::fs::rename(&temporary, &place)
                .await
                .map_err(failed)?,
        }
        self.entry(&path, &place).await
    }

    pub async fn stat(&self, path: FilePath) -> Result<Entry, FileFailed> {
        let place = self.place(&path)?;
        self.entry(&path, &place).await
    }

    /// As init browses: the directory opened now, and read a page at a time
    /// as each is asked.
    pub async fn browse(
        self: &std::sync::Arc<Self>,
        path: FilePath,
    ) -> Result<Browsing, FileFailed> {
        let place = self.place(&path)?;
        let directory = tokio::fs::read_dir(&place)
            .await
            .map_err(|error| failure(&path, error))?;
        Ok(Browsing {
            fake: std::sync::Arc::clone(self),
            path,
            directory: Some(directory),
        })
    }

    /// The fake as an init of a build before `set`.
    #[cfg(test)]
    pub fn without_set(mut self) -> Self {
        self.sets = false;
        self
    }

    /// As init's `set`, on the fake's files as this process's user.
    pub async fn set(
        &self,
        path: FilePath,
        settings: super::Settings,
    ) -> Result<Entry, FileFailed> {
        if !self.sets {
            return Err(FileFailed::Unsupported);
        }
        let place = self.place(&path)?;
        let failed = |error| failure(&path, error);
        if let Some(size) = settings.size {
            let metadata = tokio::fs::metadata(&place).await.map_err(failed)?;
            if metadata.is_dir() {
                return Err(FileFailed::IsDirectory(path));
            }
            if !metadata.is_file() {
                return Err(FileFailed::NotRegular(path));
            }
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(&place)
                .map_err(failed)?;
            file.set_len(size).map_err(failed)?;
        }
        // The owner before the mode, as init sets them: a change of owner
        // clears the set-id bits, which the mode then gives as asked.
        if settings.uid.is_some() || settings.gid.is_some() {
            std::os::unix::fs::chown(&place, settings.uid, settings.gid).map_err(failed)?;
        }
        if let Some(mode) = settings.mode {
            tokio::fs::set_permissions(&place, std::fs::Permissions::from_mode(mode & 0o7777))
                .await
                .map_err(failed)?;
        }
        if settings.accessed.is_some() || settings.modified.is_some() {
            let mut times = std::fs::FileTimes::new();
            if let Some(at) = settings.accessed {
                times = times.set_accessed(at);
            }
            if let Some(at) = settings.modified {
                times = times.set_modified(at);
            }
            let file = std::fs::File::open(&place).map_err(failed)?;
            file.set_times(times).map_err(failed)?;
        }
        self.entry(&path, &place).await
    }

    pub async fn mkdir(&self, path: FilePath, mode: Option<u32>) -> Result<Entry, FileFailed> {
        let place = self.place(&path)?;
        let failed = |error| failure(&path, error);
        match tokio::fs::metadata(&place).await {
            Ok(metadata) if metadata.is_dir() => return self.entry(&path, &place).await,
            Ok(_) => return Err(FileFailed::Exists(path)),
            Err(_) => {}
        }
        tokio::fs::create_dir_all(&place).await.map_err(failed)?;
        tokio::fs::set_permissions(
            &place,
            std::fs::Permissions::from_mode(mode.unwrap_or(NEW_DIRECTORY_MODE)),
        )
        .await
        .map_err(failed)?;
        self.entry(&path, &place).await
    }

    pub async fn remove(&self, path: FilePath, recursive: bool) -> Result<FilePath, FileFailed> {
        let place = self.place(&path)?;
        if place == self.root {
            return Err(FileFailed::Busy(path));
        }
        let failed = |error| failure(&path, error);
        let metadata = tokio::fs::symlink_metadata(&place).await.map_err(failed)?;
        let removed = match (metadata.is_dir(), recursive) {
            (true, true) => tokio::fs::remove_dir_all(&place).await,
            (true, false) => tokio::fs::remove_dir(&place).await,
            (false, _) => tokio::fs::remove_file(&place).await,
        };
        removed.map_err(failed)?;
        Ok(path)
    }

    pub async fn rename(
        &self,
        from: FilePath,
        to: FilePath,
        overwrite: bool,
    ) -> Result<Entry, FileFailed> {
        let source = self.place(&from)?;
        let destination = self.place(&to)?;
        tokio::fs::symlink_metadata(&source)
            .await
            .map_err(|error| failure(&from, error))?;
        if !overwrite && tokio::fs::symlink_metadata(&destination).await.is_ok() {
            return Err(FileFailed::Exists(to));
        }
        tokio::fs::rename(&source, &destination)
            .await
            .map_err(|error| failure(&to, error))?;
        self.entry(&to, &destination).await
    }

    pub async fn realpath(&self, path: FilePath) -> Result<FilePath, FileFailed> {
        if path.is_empty() || path.contains(&0) {
            return Err(FileFailed::BadPath);
        }
        let mut real = b"/".to_vec();
        real.extend_from_slice(normal(&path).as_os_str().as_bytes());
        Ok(real)
    }

    async fn entry(&self, path: &[u8], place: &Path) -> Result<Entry, FileFailed> {
        let failed = |error| failure(path, error);
        let own = tokio::fs::symlink_metadata(place).await.map_err(failed)?;
        let kind = kind_of(&own.file_type());
        let resolved = match kind {
            EntryType::Symlink => tokio::fs::metadata(place).await.ok(),
            _ => Some(own.clone()),
        };
        let symlink = match kind {
            EntryType::Symlink => tokio::fs::read_link(place)
                .await
                .ok()
                .map(|target| target.as_os_str().as_bytes().to_vec()),
            _ => None,
        };
        let shown = resolved.as_ref().unwrap_or(&own);
        let name = path
            .rsplit(|byte| *byte == b'/')
            .find(|part| !part.is_empty())
            .unwrap_or(b"/")
            .to_vec();
        Ok(Entry {
            name,
            path: path.to_vec(),
            kind,
            target: resolved
                .as_ref()
                .map(|metadata| kind_of(&metadata.file_type())),
            size: shown.len(),
            mode: shown.mode() & PERMISSION_BITS,
            modified: shown.modified().unwrap_or(std::time::UNIX_EPOCH),
            uid: own.uid(),
            gid: own.gid(),
            symlink,
        })
    }
}

fn kind_of(file_type: &std::fs::FileType) -> EntryType {
    if file_type.is_symlink() {
        EntryType::Symlink
    } else if file_type.is_dir() {
        EntryType::Directory
    } else if file_type.is_file() {
        EntryType::File
    } else {
        EntryType::Other
    }
}

fn normal(path: &[u8]) -> PathBuf {
    let mut parts: Vec<&OsStr> = Vec::new();
    for component in Path::new(OsStr::from_bytes(path)).components() {
        match component {
            Component::Normal(part) => parts.push(part),
            Component::ParentDir => {
                parts.pop();
            }
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
        }
    }
    parts.iter().collect()
}

fn failure(path: &[u8], error: std::io::Error) -> FileFailed {
    let path = path.to_vec();
    match error.kind() {
        ErrorKind::NotFound => FileFailed::NotFound(path),
        ErrorKind::PermissionDenied => FileFailed::Denied(path),
        ErrorKind::AlreadyExists => FileFailed::Exists(path),
        ErrorKind::IsADirectory => FileFailed::IsDirectory(path),
        ErrorKind::NotADirectory => FileFailed::NotDirectory(path),
        ErrorKind::DirectoryNotEmpty => FileFailed::NotEmpty(path),
        ErrorKind::ResourceBusy => FileFailed::Busy(path),
        ErrorKind::CrossesDevices => FileFailed::CrossDevice(path),
        ErrorKind::ReadOnlyFilesystem => FileFailed::ReadOnly(path),
        ErrorKind::InvalidFilename => FileFailed::TooLong(path),
        ErrorKind::StorageFull => FileFailed::NoSpace(path),
        _ if error.raw_os_error() == Some(libc::ELOOP) => FileFailed::Loop(path),
        _ => FileFailed::IoError(path),
    }
}

fn unreachable(error: impl std::fmt::Display) -> Unreachable {
    Unreachable(error.to_string())
}

fn pty_size(size: Size) -> pty_process::Size {
    pty_process::Size::new(
        u16::try_from(size.rows).unwrap_or(u16::MAX),
        u16::try_from(size.columns).unwrap_or(u16::MAX),
    )
}

fn signal_number(signal: Signal) -> i32 {
    match signal {
        Signal::Int => libc::SIGINT,
        Signal::Term => libc::SIGTERM,
        Signal::Kill => libc::SIGKILL,
        Signal::Hup => libc::SIGHUP,
    }
}

fn send_signal(pid: Option<u32>, signal: Signal) {
    let Some(pid) = pid.and_then(|pid| i32::try_from(pid).ok()) else {
        return;
    };
    // SAFETY: kill takes no pointers; the pid is our own child's, which has not been reaped.
    unsafe {
        libc::kill(pid, signal_number(signal));
    }
}

fn exited(status: ExitStatus) -> Exited {
    match (status.code(), status.signal()) {
        (Some(code), _) => Exited::Code(code),
        (None, Some(signal)) => Exited::Signal(signal_name(signal)),
        (None, None) => Exited::Code(-1),
    }
}

fn signal_name(signal: i32) -> String {
    let name = match signal {
        libc::SIGABRT => "ABRT",
        libc::SIGALRM => "ALRM",
        libc::SIGFPE => "FPE",
        libc::SIGHUP => "HUP",
        libc::SIGILL => "ILL",
        libc::SIGINT => "INT",
        libc::SIGKILL => "KILL",
        libc::SIGPIPE => "PIPE",
        libc::SIGQUIT => "QUIT",
        libc::SIGSEGV => "SEGV",
        libc::SIGTERM => "TERM",
        libc::SIGUSR1 => "USR1",
        libc::SIGUSR2 => "USR2",
        other => return other.to_string(),
    };
    name.to_owned()
}

async fn pump(
    mut from: impl AsyncRead + Unpin,
    to: mpsc::Sender<Written>,
    make: fn(Bytes) -> Written,
) {
    let mut buffer = vec![0; CHUNK];
    loop {
        match from.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(read) => {
                let chunk = Bytes::copy_from_slice(buffer.get(..read).unwrap_or_default());
                if to.send(make(chunk)).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn wait(
    child: &mut Child,
    timeout: Option<std::time::Duration>,
) -> std::io::Result<ExitStatus> {
    match timeout {
        Some(timeout) => match tokio::time::timeout(timeout, child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                child.start_kill()?;
                child.wait().await
            }
        },
        None => child.wait().await,
    }
}

async fn next(typed: &mut Option<mpsc::Receiver<Typed>>) -> Option<Typed> {
    match typed {
        Some(typed) => typed.recv().await,
        None => std::future::pending().await,
    }
}

async fn run_on_pipes(
    mut child: Child,
    typed: mpsc::Receiver<Typed>,
    written: mpsc::Sender<Written>,
    timeout: Option<std::time::Duration>,
) {
    let mut stdin = child.stdin.take();
    let output = child
        .stdout
        .take()
        .map(|stdout| tokio::spawn(pump(stdout, written.clone(), Written::Output)));
    let errors = child
        .stderr
        .take()
        .map(|stderr| tokio::spawn(pump(stderr, written.clone(), Written::Errors)));
    let pid = child.id();
    let status = {
        let waited = wait(&mut child, timeout);
        tokio::pin!(waited);
        let mut typed = Some(typed);
        let mut gone = false;
        loop {
            tokio::select! {
                status = &mut waited => break status,
                () = written.closed(), if !gone => {
                    send_signal(pid, Signal::Hup);
                    gone = true;
                }
                said = next(&mut typed) => match said {
                    Some(Typed::Chunk(bytes)) => {
                        if let Some(input) = stdin.as_mut()
                            && input.write_all(&bytes).await.is_err()
                        {
                            stdin = None;
                        }
                    }
                    Some(Typed::End) => stdin = None,
                    None => {
                        stdin = None;
                        typed = None;
                    }
                    Some(Typed::Resize(_)) => {}
                    Some(Typed::Signal(signal)) => send_signal(pid, signal),
                },
            }
        }
    };
    for pumped in [output, errors].into_iter().flatten() {
        let _ = pumped.await;
    }
    let ended = match status {
        Ok(status) => exited(status),
        Err(_) => Exited::Code(-1),
    };
    let _ = written.send(Written::Exited(ended)).await;
}

async fn run_on_terminal(
    mut child: Child,
    pty: pty_process::Pty,
    typed: mpsc::Receiver<Typed>,
    written: mpsc::Sender<Written>,
    timeout: Option<std::time::Duration>,
) {
    let (reading, mut writing) = pty.into_split();
    let output = tokio::spawn(pump(reading, written.clone(), Written::Output));
    let pid = child.id();
    let status = {
        let waited = wait(&mut child, timeout);
        tokio::pin!(waited);
        let mut typed = Some(typed);
        let mut gone = false;
        loop {
            tokio::select! {
                status = &mut waited => break status,
                () = written.closed(), if !gone => {
                    send_signal(pid, Signal::Hup);
                    gone = true;
                }
                said = next(&mut typed) => match said {
                    Some(Typed::Chunk(bytes)) => {
                        let _ = writing.write_all(&bytes).await;
                    }
                    Some(Typed::Resize(size)) => {
                        let _ = writing.resize(pty_size(size));
                    }
                    Some(Typed::Signal(signal)) => send_signal(pid, signal),
                    Some(Typed::End) => {}
                    None => typed = None,
                },
            }
        }
    };
    let _ = tokio::time::timeout(std::time::Duration::from_millis(200), output).await;
    let ended = match status {
        Ok(status) => exited(status),
        Err(_) => Exited::Code(-1),
    };
    let _ = written.send(Written::Exited(ended)).await;
}

/// At most `length` bytes of the fake's opened `file` from `offset`.
pub(super) async fn piece(
    file: Arc<std::fs::File>,
    path: &FilePath,
    offset: u64,
    length: u32,
) -> Result<Bytes, FileFailed> {
    let length = usize::try_from(length).unwrap_or(usize::MAX);
    let read = tokio::task::spawn_blocking(move || {
        use std::os::unix::fs::FileExt;
        let mut bytes = vec![0u8; length];
        let mut filled = 0;
        while filled < length {
            match file.read_at(&mut bytes[filled..], offset.saturating_add(filled as u64)) {
                Ok(0) => break,
                Ok(count) => filled += count,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        bytes.truncate(filled);
        Ok(Bytes::from(bytes))
    })
    .await
    .map_err(|error| FileFailed::Unreachable(error.to_string()))?;
    read.map_err(|error| failure(path, error))
}

/// A directory the fake browses: read a page at a time, as asked.
pub struct Browsing {
    fake: std::sync::Arc<Fake>,
    path: FilePath,
    directory: Option<tokio::fs::ReadDir>,
}

impl Browsing {
    pub async fn page(&mut self, most: usize) -> Result<Vec<Entry>, FileFailed> {
        let mut entries = Vec::new();
        while entries.len() < most {
            let Some(directory) = self.directory.as_mut() else {
                break;
            };
            let Some(found) = directory
                .next_entry()
                .await
                .map_err(|error| failure(&self.path, error))?
            else {
                self.directory = None;
                break;
            };
            let mut inner = self.path.clone();
            if inner.last() != Some(&b'/') {
                inner.push(b'/');
            }
            inner.extend_from_slice(found.file_name().as_bytes());
            entries.push(self.fake.entry(&inner, &found.path()).await?);
        }
        Ok(entries)
    }
}
