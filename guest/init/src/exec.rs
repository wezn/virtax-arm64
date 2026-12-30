use std::collections::{HashMap, VecDeque};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use nix::pty::Winsize;
use tokio::io::unix::AsyncFd;
use tokio::sync::{Notify, mpsc};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Code, Status, Streaming};
use virtax_init_proto::init::{
    ExecNameTaken, ExecRequest, Exited, ForgetAnswer, JoinRequest, Joined, NoSuchExec, NoSuchUser,
    Signal, Taken, Terminal, Typed, Written, exited, typed, written,
};

use crate::channel;
use crate::machine::{self, Machine};
use crate::spawn::{self, Ending, Stdio};
use crate::users;

const DRAIN: Duration = Duration::from_millis(20);
const END_OF_TEXT: u8 = 0x04;
const CHUNK: usize = 128 * 1024;
/// The most of what a kept command wrote that is kept, also while somebody
/// has it, so that a call that breaks loses nothing a join can ask again.
const KEPT_MOST: usize = 4 << 20;
/// The most a join that does not say what it had is given of what nobody
/// had.
const UNSAID_MOST: u64 = 1 << 20;
/// How long a kept command that ended while nobody had it is remembered.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(60 * 60);
/// The most init keeps of what kept commands wrote, all of them together.
const KEPT_ALL_MOST: usize = 64 << 20;

/// The most init keeps of what kept commands wrote, all together on this
/// machine: [`KEPT_ALL_MOST`], or an eighth of its memory where that is less.
static KEPT_BOUND: LazyLock<usize> =
    LazyLock::new(|| memory().map_or(KEPT_ALL_MOST, |total| KEPT_ALL_MOST.min(total / 8)));

/// How many bytes of what kept commands wrote init keeps now.
static KEPT_ALL: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The order things happen in to kept commands: each piece kept of what they
/// wrote, and each end, is given the next.
static ORDER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn next_in_order() -> u64 {
    ORDER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// The machine's memory, as the kernel says it.
fn memory() -> Option<usize> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = meminfo.lines().find(|line| line.starts_with("MemTotal:"))?;
    let kib: usize = line.split_whitespace().nth(1)?.parse().ok()?;
    kib.checked_mul(1024)
}

type Answers = mpsc::Sender<Result<Written, Status>>;
type Typing = std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Option<Typed>> + Send>>;

/// What reaches a command's input: what its caller types, or that the caller
/// that had it went away.
enum Input {
    Typed(Typed),
    Gone,
    /// The library hands off: what was typed before this is put on the
    /// input, then the typing stops.
    Handing,
}

/// The caller that has a command now: where what it writes goes, from
/// which byte of it on, and the task that passes on what it types.
struct Holder {
    id: u64,
    send: Answers,
    from: u64,
    /// The end of what was handed to it so far.
    sent: u64,
    typing: tokio::task::JoinHandle<()>,
}

#[derive(Default)]
struct Held {
    holder: Option<Holder>,
    /// The last [`KEPT_MOST`] of what a kept command wrote, output and
    /// errors as they came, beginning at byte `tail_from` of all of it.
    tail: VecDeque<Written>,
    /// When each piece of `tail` was kept, in [`ORDER`].
    tail_order: VecDeque<u64>,
    tail_bytes: usize,
    tail_from: u64,
    /// How many bytes of output and errors the command wrote.
    wrote: u64,
    /// From which byte on nobody had what the command wrote, while nobody
    /// has it.
    unheld_from: Option<u64>,
    /// How many bytes of what was typed went to the command's input.
    read: u64,
    ended: Option<Written>,
    /// Handed by the library before with nothing to follow it by and no
    /// end: its first join is told so and ends.
    lost: bool,
    next: u64,
}

/// A command run inside, and who has it.
struct Command {
    name: Option<String>,
    held: Mutex<Held>,
    changed: Notify,
    input: mpsc::Sender<Input>,
    /// Where its session gives back its descriptors when the library hands
    /// off (a kept command with a name alone), and is told to.
    handing: Mutex<Option<tokio::sync::oneshot::Sender<HandedIo>>>,
    hand: Notify,
    /// The command's pid and its reporter's, once it runs.
    pids: Mutex<Option<(i32, i32)>>,
    /// How many bytes of what was typed were written to its input: `read`
    /// counts them once queued, and comes down to this at a hand-off, where
    /// what was queued and not written is let go and typed again.
    typed_in: std::sync::atomic::AtomicU64,
    /// Whether the command has ended: from the moment its end is known, before
    /// it is handed to whoever has it.
    exited: std::sync::atomic::AtomicBool,
    /// When it ended, in [`ORDER`]; `u64::MAX` while it runs.
    ended_order: std::sync::atomic::AtomicU64,
}

/// What a session of a kept command gives back at a hand-off: its own copies
/// of the command's descriptors, as raw numbers the next library takes, and
/// what is left of its timeout.
struct HandedIo {
    input: Option<i32>,
    output: Option<i32>,
    errors: Option<i32>,
    terminal: Option<i32>,
    report: i32,
    timeout_left: Option<Duration>,
}

impl Command {
    fn new(name: Option<String>, input: mpsc::Sender<Input>, held: Held) -> Self {
        let typed_in = std::sync::atomic::AtomicU64::new(held.read);
        let exited = std::sync::atomic::AtomicBool::new(held.ended.is_some());
        let ended_order = std::sync::atomic::AtomicU64::new(match held.ended {
            Some(_) => next_in_order(),
            None => u64::MAX,
        });
        KEPT_ALL.fetch_add(held.tail_bytes, std::sync::atomic::Ordering::Relaxed);
        Self {
            typed_in,
            exited,
            ended_order,
            name,
            held: Mutex::new(held),
            changed: Notify::new(),
            input,
            handing: Mutex::new(None),
            hand: Notify::new(),
            pids: Mutex::new(None),
        }
    }
}

/// The kept commands that have a name, by it.
static KEPT: LazyLock<Mutex<HashMap<String, Arc<Command>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn kept() -> std::sync::MutexGuard<'static, HashMap<String, Arc<Command>>> {
    KEPT.lock().unwrap_or_else(PoisonError::into_inner)
}

fn size_of(said: &Written) -> usize {
    match &said.written {
        Some(written::Written::Output(bytes) | written::Written::Errors(bytes)) => bytes.len(),
        _ => 0,
    }
}

impl Command {
    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts what the command wrote and, for a kept command with a name,
    /// keeps the last [`KEPT_MOST`] of it: the bytes `start..end` of all it
    /// wrote.
    fn keep(&self, held: &mut Held, said: &Written) -> (u64, u64) {
        let start = held.wrote;
        held.wrote += size_of(said) as u64;
        if self.name.is_none() {
            return (start, held.wrote);
        }
        held.tail_bytes += size_of(said);
        KEPT_ALL.fetch_add(size_of(said), std::sync::atomic::Ordering::Relaxed);
        held.tail.push_back(said.clone());
        held.tail_order.push_back(next_in_order());
        while held.tail_bytes > KEPT_MOST {
            let over = held.tail_bytes - KEPT_MOST;
            if !Self::let_go_of_front(held, over) {
                break;
            }
        }
        (start, held.wrote)
    }

    /// Lets go of at most `over` bytes of the oldest piece kept of what the
    /// command wrote, the whole piece when it is no larger; false when
    /// nothing is kept.
    fn let_go_of_front(held: &mut Held, over: usize) -> bool {
        let Some(front) = held.tail.front_mut() else {
            return false;
        };
        let gone = match &mut front.written {
            Some(written::Written::Output(bytes) | written::Written::Errors(bytes))
                if bytes.len() > over =>
            {
                bytes.drain(..over);
                over
            }
            _ => {
                let size = size_of(front);
                held.tail.pop_front();
                held.tail_order.pop_front();
                size
            }
        };
        held.tail_bytes -= gone;
        held.tail_from += gone as u64;
        KEPT_ALL.fetch_sub(gone, std::sync::atomic::Ordering::Relaxed);
        true
    }

    /// Lets go of all that is kept of what the command wrote.
    fn let_go(&self) {
        let mut held = self.held();
        KEPT_ALL.fetch_sub(held.tail_bytes, std::sync::atomic::Ordering::Relaxed);
        held.tail_from += held.tail_bytes as u64;
        held.tail.clear();
        held.tail_order.clear();
        held.tail_bytes = 0;
    }

    /// What a join is given of what the command wrote: from byte `from` on
    /// of all it wrote, of what is kept; how many bytes from `from` on are no
    /// longer kept.
    fn kept_from(held: &Held, from: u64) -> (Vec<Written>, u64) {
        let missed = held.tail_from.saturating_sub(from);
        let mut at = held.tail_from;
        let mut given = Vec::new();
        for said in &held.tail {
            let size = size_of(said) as u64;
            let end = at + size;
            if end > from {
                let mut said = said.clone();
                if at < from
                    && let Some(written::Written::Output(bytes) | written::Written::Errors(bytes)) =
                        &mut said.written
                {
                    bytes.drain(..usize::try_from(from - at).unwrap_or(usize::MAX));
                }
                given.push(said);
            }
            at = end;
        }
        (given, missed)
    }

    /// The caller `id` went away: nobody has the command until a join.
    fn lost(&self, id: u64) {
        let mut held = self.held();
        if held.holder.as_ref().is_some_and(|holder| holder.id == id) {
            if let Some(holder) = held.holder.take() {
                holder.typing.abort();
                held.unheld_from = Some(holder.sent.max(held.unheld_from.unwrap_or(0)));
            }
            drop(held);
            self.changed.notify_waiters();
        }
    }

    /// Gives the command to a caller: what it writes goes to `send` from now
    /// on, and what arrives in `typing` is its input. A caller that had it is
    /// told it was taken, and its call ends.
    fn hold(
        self: &Arc<Self>,
        held: &mut Held,
        send: Answers,
        from: u64,
        first: Option<Typed>,
        typing: Typing,
    ) {
        held.next += 1;
        let id = held.next;
        held.unheld_from = None;
        let command = Arc::clone(self);
        let typing = tokio::spawn(async move {
            let mut typing = typing;
            if let Some(first) = first
                && !command.type_in(id, first).await
            {
                return;
            }
            while let Some(typed) = typing.next().await {
                if let Some(typed) = typed
                    && !command.type_in(id, typed).await
                {
                    return;
                }
            }
            let holds = command
                .held()
                .holder
                .as_ref()
                .is_some_and(|holder| holder.id == id);
            if holds {
                let _ = command.input.send(Input::Gone).await;
            }
        });
        if let Some(earlier) = held.holder.replace(Holder {
            id,
            send,
            from,
            sent: from,
            typing,
        }) {
            earlier.typing.abort();
            tokio::spawn(async move {
                let taken = written::Written::Taken(Taken {});
                let _ = earlier.send.send(Ok(written(taken))).await;
            });
        }
        self.changed.notify_waiters();
    }

    /// Puts what caller `id` typed on the command's input, counting its bytes
    /// as read, only while that caller has the command: what a join is told
    /// was read is all that reaches the input from the callers before it.
    /// False once the input or the caller is gone.
    async fn type_in(&self, id: u64, typed: Typed) -> bool {
        if let Some(typed::Typed::Signal(sent)) = &typed.typed
            && let Some(sent) = self.signalled(id, *sent)
        {
            return sent;
        }
        let Ok(permit) = self.input.reserve().await else {
            return false;
        };
        let mut held = self.held();
        if held.holder.as_ref().is_none_or(|holder| holder.id != id) {
            return false;
        }
        if let Some(typed::Typed::Chunk(chunk)) = &typed.typed {
            held.read += chunk.bytes.len() as u64;
        }
        permit.send(Input::Typed(typed));
        true
    }

    /// A signal caller `id` typed, sent to the command at once, as a
    /// terminal's is, whatever input before it the command has not read:
    /// Some(true) once sent, Some(false) when that caller does not have the
    /// command, and None while the command has not started yet, when the
    /// signal waits its turn in the input. A signal typed once the command's
    /// pid is known goes at once, so it can overtake one still queued from
    /// before the pid was known: two such signals can arrive swapped.
    fn signalled(&self, id: u64, sent: i32) -> Option<bool> {
        if self
            .held()
            .holder
            .as_ref()
            .is_none_or(|holder| holder.id != id)
        {
            return Some(false);
        }
        let pid = (*self.pids.lock().unwrap_or_else(PoisonError::into_inner))?.0;
        if !self.exited.load(std::sync::atomic::Ordering::Acquire)
            && let Ok(sent) = Signal::try_from(sent)
        {
            signal(pid, sent);
        }
        Some(true)
    }

    /// Passes on what the command wrote to whoever has it, keeping it as
    /// [`Command::keep`] does; false when nobody had it.
    async fn deliver(&self, said: Written) -> bool {
        let (_, end) = self.keep(&mut self.held(), &said);
        bound();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let target = {
                let mut held = self.held();
                match held.holder.as_ref() {
                    Some(holder) if end <= holder.from => return true,
                    Some(holder) => (holder.id, holder.send.clone()),
                    None => {
                        if held.unheld_from.is_none() {
                            held.unheld_from = Some(end - size_of(&said) as u64);
                        }
                        return false;
                    }
                }
            };
            let (id, send) = target;
            tokio::select! {
                sent = send.send(Ok(said.clone())) => match sent {
                    Ok(()) => {
                        if let Some(holder) = self.held().holder.as_mut().filter(|holder| holder.id == id) {
                            holder.sent = holder.sent.max(end);
                        }
                        return true;
                    }
                    Err(_) => self.lost(id),
                },
                () = &mut changed => {}
            }
        }
    }

    /// Resolves once the caller that has the command has gone away.
    async fn caller_gone(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let target = self
                .held()
                .holder
                .as_ref()
                .map(|holder| (holder.id, holder.send.clone()));
            let Some((id, send)) = target else {
                return;
            };
            tokio::select! {
                () = send.closed() => {
                    self.lost(id);
                    return;
                }
                () = &mut changed => {}
            }
        }
    }

    /// Says how the command ended to whoever has it; with nobody to tell, a
    /// kept command remembers it for the first join, or for an hour.
    async fn finish(self: &Arc<Self>, ending: Written) {
        self.ended_order
            .store(next_in_order(), std::sync::atomic::Ordering::Relaxed);
        self.exited
            .store(true, std::sync::atomic::Ordering::Release);
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let target = {
                let mut held = self.held();
                match held.holder.as_ref() {
                    Some(holder) => (holder.id, holder.send.clone()),
                    None => {
                        if self.name.is_some() {
                            held.ended = Some(ending);
                            self.changed.notify_waiters();
                            let command = Arc::clone(self);
                            tokio::spawn(async move {
                                tokio::time::sleep(FORGOTTEN_AFTER).await;
                                command.forget();
                            });
                        }
                        return;
                    }
                }
            };
            let (id, send) = target;
            tokio::select! {
                sent = send.send(Ok(ending.clone())) => match sent {
                    Ok(()) => {
                        let mut held = self.held();
                        if let Some(holder) = held.holder.take() {
                            holder.typing.abort();
                        }
                        // An end handed to a call that may have broken is
                        // not yet told: a kept command keeps it for a join
                        // that has had everything, or for an hour.
                        if self.name.is_some() {
                            held.ended = Some(ending);
                            drop(held);
                            let command = Arc::clone(self);
                            tokio::spawn(async move {
                                tokio::time::sleep(FORGOTTEN_AFTER).await;
                                command.forget();
                            });
                        }
                        return;
                    }
                    Err(_) => self.lost(id),
                },
                () = &mut changed => {}
            }
        }
    }

    /// Takes the command out of the kept ones, when it is still the one kept
    /// under its name.
    fn forget(self: &Arc<Self>) {
        let Some(name) = &self.name else {
            return;
        };
        {
            let mut kept = kept();
            if kept.get(name).is_some_and(|found| Arc::ptr_eq(found, self)) {
                kept.remove(name);
            }
        }
        self.let_go();
    }
}

impl Drop for Command {
    fn drop(&mut self) {
        let held = self.held.get_mut().unwrap_or_else(PoisonError::into_inner);
        KEPT_ALL.fetch_sub(held.tail_bytes, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Holds what init keeps of what kept commands wrote to [`KEPT_BOUND`]:
/// past it, the commands that ended are forgotten, the one that ended
/// longest ago first, and after them the oldest of what the running ones
/// wrote is let go, which their join is told as bytes gone.
fn bound() {
    bound_to(*KEPT_BOUND);
}

fn bound_to(most: usize) {
    use std::sync::atomic::Ordering;
    let over = || KEPT_ALL.load(Ordering::Relaxed) > most;
    if !over() {
        return;
    }
    let commands: Vec<Arc<Command>> = kept().values().cloned().collect();
    let mut ended: Vec<(u64, &Arc<Command>)> = commands
        .iter()
        .map(|command| (command.ended_order.load(Ordering::Relaxed), command))
        .filter(|(order, _)| *order != u64::MAX)
        .collect();
    ended.sort_by_key(|(order, _)| *order);
    for (_, command) in ended {
        if !over() {
            return;
        }
        tracing::info!(
            exec = command.name.as_deref(),
            "a kept command that ended is forgotten: all that kept commands wrote is at its bound"
        );
        command.forget();
    }
    let mut told = false;
    while over() {
        let oldest = commands
            .iter()
            .filter(|command| command.ended_order.load(Ordering::Relaxed) == u64::MAX)
            .filter_map(|command| {
                let order = command.held().tail_order.front().copied()?;
                Some((order, command))
            })
            .min_by_key(|(order, _)| *order);
        let Some((_, command)) = oldest else {
            return;
        };
        if !told {
            told = true;
            tracing::info!(
                exec = command.name.as_deref(),
                "the oldest of what running kept commands wrote is let go: all that kept commands wrote is at its bound"
            );
        }
        let over = KEPT_ALL.load(Ordering::Relaxed).saturating_sub(most);
        Command::let_go_of_front(&mut command.held(), over.max(1));
    }
}

/// A command not yet held by its call: should the call end before it is (its caller gone while the command starts),
/// its name is let go.
struct Unheld(Option<Arc<Command>>);

impl Drop for Unheld {
    fn drop(&mut self) {
        if let Some(command) = self.0.take() {
            command.forget();
        }
    }
}

fn exec_name_taken(exec: String) -> Status {
    virtax_guest_program::failure(
        Code::FailedPrecondition,
        "a command of that name runs in the machine already",
        "virtax.init.ExecNameTaken",
        &ExecNameTaken { exec },
    )
}

fn no_such_exec(exec: String) -> Status {
    virtax_guest_program::failure(
        Code::NotFound,
        "no command of that name is kept in the machine",
        "virtax.init.NoSuchExec",
        &NoSuchExec { exec },
    )
}

/// Forgets the kept command `name` once its caller has had its end: nothing
/// of what it wrote is kept from then on, and a join of it is NoSuchExec.
/// One that still runs is left as it is (false).
pub fn forget(name: String) -> Result<ForgetAnswer, Status> {
    let forgotten = {
        let mut kept = kept();
        let Some(command) = kept.get(&name) else {
            return Err(no_such_exec(name));
        };
        if !command.exited.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(ForgetAnswer { forgotten: false });
        }
        kept.remove(&name)
    };
    if let Some(command) = forgotten {
        command.let_go();
    }
    Ok(ForgetAnswer { forgotten: true })
}

fn typing_of_exec(requests: Streaming<ExecRequest>) -> Typing {
    Box::pin(requests.map_while(Result::ok).map(|request| request.typed))
}

fn typing_of_join(requests: Streaming<JoinRequest>) -> Typing {
    Box::pin(requests.map_while(Result::ok).map(|request| request.typed))
}

enum Io {
    Pipes {
        /// None once what is typed was ended.
        input: Option<AsyncFd<OwnedFd>>,
        output: AsyncFd<OwnedFd>,
        errors: AsyncFd<OwnedFd>,
    },
    Terminal(Arc<AsyncFd<OwnedFd>>),
}

fn written(written: written::Written) -> Written {
    Written {
        written: Some(written),
    }
}

fn ending(ending: Ending) -> Written {
    let exited = match ending {
        Ending::Code(code) => exited::Exited::Code(code),
        Ending::Signal(signal) => exited::Exited::Signal(spawn::signal_name(signal)),
    };
    written(written::Written::Exited(Exited {
        exited: Some(exited),
    }))
}

fn window(terminal: &Terminal) -> Winsize {
    Winsize {
        ws_row: u16::try_from(terminal.rows).unwrap_or(u16::MAX),
        ws_col: u16::try_from(terminal.columns).unwrap_or(u16::MAX),
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

fn resize(terminal: &AsyncFd<OwnedFd>, columns: u32, rows: u32) {
    let size = window(&Terminal { columns, rows });
    // SAFETY: TIOCSWINSZ reads a winsize from a local that lives across the call.
    unsafe { libc::ioctl(terminal.as_raw_fd(), libc::TIOCSWINSZ, &raw const size) };
}

fn signal(pid: i32, signal: Signal) {
    let signal = match signal {
        Signal::Int => libc::SIGINT,
        Signal::Term => libc::SIGTERM,
        Signal::Kill => libc::SIGKILL,
        Signal::Hup => libc::SIGHUP,
    };
    // SAFETY: kill takes plain numbers; the group is the command's own session.
    if unsafe { libc::kill(-pid, signal) } < 0 {
        // SAFETY: as above, the command alone.
        unsafe { libc::kill(pid, signal) };
    }
}

pub(crate) fn no_such_user(users::NoSuchUser(user): users::NoSuchUser) -> Status {
    virtax_guest_program::failure(
        Code::InvalidArgument,
        "the machine has no such user",
        "virtax.init.NoSuchUser",
        &NoSuchUser { user },
    )
}

pub async fn exec(
    machine: Arc<Machine>,
    mut requests: Streaming<ExecRequest>,
) -> Result<BoxStream<Written>, Status> {
    let first = requests
        .message()
        .await?
        .ok_or_else(|| Status::invalid_argument("an exec needs its request"))?;
    if first.command.is_empty() {
        return Err(Status::invalid_argument("an exec needs a command"));
    }
    let user = users::find(Path::new("/"), first.user.as_deref()).map_err(no_such_user)?;
    let terminal = first.terminal;
    let variables = crate::environment::of_an_exec(
        &machine.variables(),
        &user,
        first.env.clone(),
        Path::new("/"),
    );
    let cwd = first.cwd.as_ref().map_or_else(
        || {
            Some(user.home.clone())
                .filter(|home| home.is_dir())
                .unwrap_or_else(|| PathBuf::from("/"))
        },
        PathBuf::from,
    );
    let (stdio, io) = match &terminal {
        Some(size) => {
            let pty = nix::pty::openpty(Some(&window(size)), None)
                .map_err(|error| Status::internal(error.to_string()))?;
            nix::fcntl::fcntl(
                &pty.master,
                nix::fcntl::FcntlArg::F_SETFD(nix::fcntl::FdFlag::FD_CLOEXEC),
            )
            .map_err(|error| Status::internal(error.to_string()))?;
            let master =
                channel::own(pty.master).map_err(|error| Status::internal(error.to_string()))?;
            (Stdio::Terminal(pty.slave), Io::Terminal(Arc::new(master)))
        }
        None => {
            let pipes = || {
                nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC)
                    .map_err(|error| Status::internal(error.to_string()))
            };
            let (input_end, input) = pipes()?;
            let (output, output_end) = pipes()?;
            let (errors, errors_end) = pipes()?;
            let own =
                |fd: OwnedFd| channel::own(fd).map_err(|error| Status::internal(error.to_string()));
            (
                Stdio::Pipes {
                    input: input_end,
                    output: output_end,
                    errors: errors_end,
                },
                Io::Pipes {
                    input: Some(own(input)?),
                    output: own(output)?,
                    errors: own(errors)?,
                },
            )
        }
    };
    let keep = first.keep.unwrap_or(false);
    let name = first.name.clone().filter(|name| keep && !name.is_empty());
    let (input, typed) = mpsc::channel(64);
    let command = Arc::new(Command::new(name.clone(), input, Held::default()));
    if let Some(name) = &name {
        let mut kept = kept();
        let runs = kept
            .get(name)
            .is_some_and(|found| found.held().ended.is_none());
        if runs {
            return Err(exec_name_taken(name.clone()));
        }
        if let Some(ended) = kept.insert(name.clone(), Arc::clone(&command)) {
            ended.let_go();
        }
    }
    let mut unheld = Unheld(Some(Arc::clone(&command)));
    let plan = match machine::plan(&first.command, &variables, &cwd, user, stdio) {
        Ok(plan) => plan,
        Err(error) => {
            command.forget();
            return Err(Status::internal(error.to_string()));
        }
    };
    let timeout = first
        .timeout
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok());
    let deadline = timeout.and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));
    let world = machine.world();
    let starting = tokio::task::spawn_blocking(move || {
        let starting = spawn::join(&plan, world.as_ref().map(AsFd::as_fd));
        drop(plan);
        starting
    })
    .await
    .map_err(|error| Status::internal(error.to_string()));
    let (send, receive) = mpsc::channel(64);
    let joined = match starting {
        Ok(Ok(mut starting)) => {
            let pid = starting.pid;
            let pidfd = starting.pidfd.take();
            let started = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, starting.started()).await,
                None => Ok(starting.started().await),
            };
            match started {
                Ok(started) => Ok(started),
                Err(_) => {
                    let killed = pidfd.as_ref().is_some_and(|pidfd| {
                        // SAFETY: pidfd_send_signal takes the pidfd this call owns and plain numbers.
                        let sent = unsafe {
                            libc::syscall(
                                libc::SYS_pidfd_send_signal,
                                pidfd.as_raw_fd(),
                                libc::SIGKILL,
                                std::ptr::null::<libc::siginfo_t>(),
                                0,
                            )
                        };
                        sent == 0
                    });
                    tracing::info!(
                        pid,
                        pidfd = pidfd.as_ref().map(AsRawFd::as_raw_fd),
                        killed,
                        "a command did not start before its timeout; it is killed"
                    );
                    command.forget();
                    let _ = send.send(Ok(ending(Ending::Signal(libc::SIGKILL)))).await;
                    return Ok(Box::pin(ReceiverStream::new(receive)));
                }
            }
        }
        Ok(Err(error)) => Ok(Err(error)),
        Err(status) => Err(status),
    };
    let timeout =
        deadline.map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
    match joined {
        Ok(Ok(joined)) => {
            unheld.0 = None;
            command.hold(
                &mut command.held(),
                send,
                0,
                first.typed,
                typing_of_exec(requests),
            );
            tokio::spawn(session(io, joined, typed, timeout, command, keep));
        }
        Ok(Err(error)) => {
            command.forget();
            let said = format!("cannot run {}: {error}\n", first.command.join(" ")).into_bytes();
            let said = match terminal {
                Some(_) => written::Written::Output(said),
                None => written::Written::Errors(said),
            };
            let _ = send.send(Ok(written(said))).await;
            let _ = send.send(Ok(ending(Ending::Code(127)))).await;
        }
        Err(status) => {
            command.forget();
            return Err(status);
        }
    }
    Ok(Box::pin(ReceiverStream::new(receive)))
}

/// Takes up a kept command by its name: first how much of what was typed it
/// has read, then what it wrote that the caller has not had (from `had` on
/// when the caller says it, how many bytes of that are gone when they are no
/// longer kept; what nobody had, the last megabyte at most, when it does
/// not), then what it writes; what arrives in `requests` is its input from
/// now on. A command that ended says how; it is forgotten once a join that
/// had everything is told.
pub async fn join(mut requests: Streaming<JoinRequest>) -> Result<BoxStream<Written>, Status> {
    let first = requests
        .message()
        .await?
        .ok_or_else(|| Status::invalid_argument("a join needs its request"))?;
    let Some(command) = kept().get(&first.exec).cloned() else {
        return Err(no_such_exec(first.exec));
    };
    let mut held = command.held();
    let from = match first.had {
        Some(had) => had.min(held.wrote),
        None => held
            .unheld_from
            .unwrap_or(held.wrote)
            .max(held.wrote.saturating_sub(UNSAID_MOST)),
    };
    let (given, missed) = Command::kept_from(&held, from);
    let (send, receive) = mpsc::channel(given.len() + 66);
    let _ = send.try_send(Ok(written(written::Written::Joined(Joined {
        read: held.read,
    }))));
    if missed > 0 {
        let _ = send.try_send(Ok(written(written::Written::Missed(missed))));
    }
    for said in given {
        let _ = send.try_send(Ok(said));
    }
    // A command lost at a replace is told, after its tail, as one init does
    // not know: no caller joins again for nothing. Why goes to init's log.
    if held.lost {
        tracing::warn!(exec = %first.exec, "a kept command was lost when init's library was replaced: the next one could not follow it, and how it ends is not known");
        let _ = send.try_send(Err(no_such_exec(first.exec.clone())));
        let told = first.had.is_none_or(|had| had >= held.wrote);
        drop(held);
        if told {
            command.forget();
        }
        return Ok(Box::pin(ReceiverStream::new(receive)));
    }
    match held.ended.clone() {
        Some(ending) => {
            let _ = send.try_send(Ok(ending));
            // Told to a join that had everything, or that does not say what
            // it had and so is given all it will ask for, the end is told.
            let told = first.had.is_none_or(|had| had >= held.wrote);
            drop(held);
            if told {
                command.forget();
            }
        }
        None => {
            let wrote = held.wrote;
            command.hold(
                &mut held,
                send,
                wrote,
                first.typed,
                typing_of_join(requests),
            );
        }
    }
    Ok(Box::pin(ReceiverStream::new(receive)))
}

async fn type_in(
    pid: i32,
    (input, copy): (Option<AsyncFd<OwnedFd>>, InputCopy),
    terminal: Option<Arc<AsyncFd<OwnedFd>>>,
    mut typed: mpsc::Receiver<Input>,
    keep: bool,
    command: Arc<Command>,
) {
    let named = command.name.is_some();
    let counted = &command.typed_in;
    let mut input = input;
    let end = |input: &mut Option<AsyncFd<OwnedFd>>| {
        *input = None;
        copy.lock().unwrap_or_else(PoisonError::into_inner).take();
    };
    loop {
        let typed = match typed.recv().await {
            Some(Input::Typed(typed)) => typed,
            Some(Input::Handing) => return,
            Some(Input::Gone) if named => continue,
            Some(Input::Gone) | None => {
                match &terminal {
                    Some(_) if keep => {}
                    Some(terminal) => {
                        let _ = channel::write_all(terminal, &[END_OF_TEXT]).await;
                    }
                    None => end(&mut input),
                }
                drop(input);
                return;
            }
        };
        match typed.typed {
            Some(typed::Typed::Chunk(chunk)) => {
                let written = match (&input, &terminal) {
                    (_, Some(terminal)) => {
                        channel::write_counting(terminal, &chunk.bytes, counted).await
                    }
                    (Some(input), None) => {
                        channel::write_counting(input, &chunk.bytes, counted).await
                    }
                    (None, None) => Ok(()),
                };
                if let Err(error) = written {
                    tracing::debug!(%error, "the command takes no more input");
                }
            }
            Some(typed::Typed::Resize(size)) => {
                if let Some(terminal) = &terminal {
                    resize(terminal, size.columns, size.rows);
                }
            }
            Some(typed::Typed::Signal(sent)) => {
                if let Ok(sent) = Signal::try_from(sent) {
                    signal(pid, sent);
                }
            }
            Some(typed::Typed::End(_)) => match &terminal {
                Some(terminal) => {
                    let _ = channel::write_all(terminal, &[END_OF_TEXT]).await;
                }
                None => end(&mut input),
            },
            None => {}
        }
    }
}

async fn read_some(from: &AsyncFd<OwnedFd>, buffer: &mut [u8]) -> usize {
    channel::read(from, buffer).await.unwrap_or(0)
}

/// A kept command's own copies of its descriptors.
struct Copies {
    /// Shared with the typing, which closes it when the input ends.
    input: InputCopy,
    output: Option<OwnedFd>,
    errors: Option<OwnedFd>,
    terminal: Option<OwnedFd>,
    report: OwnedFd,
}

/// A kept command's own copy of its input pipe, which the typing lets go of
/// when the input is ended.
type InputCopy = Arc<Mutex<Option<OwnedFd>>>;

impl Copies {
    fn of(io: &Io, report: &OwnedFd) -> std::io::Result<Self> {
        let copy = |fd: &AsyncFd<OwnedFd>| fd.get_ref().try_clone();
        Ok(match io {
            Io::Pipes {
                input,
                output,
                errors,
            } => Self {
                input: Arc::new(Mutex::new(input.as_ref().map(copy).transpose()?)),
                output: Some(copy(output)?),
                errors: Some(copy(errors)?),
                terminal: None,
                report: report.try_clone()?,
            },
            Io::Terminal(terminal) => Self {
                input: InputCopy::default(),
                output: None,
                errors: None,
                terminal: Some(copy(terminal)?),
                report: report.try_clone()?,
            },
        })
    }

    fn handed(self, timeout_left: Option<Duration>) -> HandedIo {
        use std::os::fd::IntoRawFd;
        HandedIo {
            input: self
                .input
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .map(IntoRawFd::into_raw_fd),
            output: self.output.map(IntoRawFd::into_raw_fd),
            errors: self.errors.map(IntoRawFd::into_raw_fd),
            terminal: self.terminal.map(IntoRawFd::into_raw_fd),
            report: self.report.into_raw_fd(),
            timeout_left,
        }
    }
}

/// How long the hand-off waits for a kept command's session to give back
/// its descriptors.
const HANDING: Duration = Duration::from_secs(2);

/// How long a session handing off puts what was typed on the command's
/// input before it gives its descriptors back.
const TYPED_WITHIN: Duration = Duration::from_secs(1);

/// The kept commands with a name, for the next library: each one's session
/// stopped between two reads and its descriptors given, its caller let go
/// (it breaks with the call and joins the next library again), what it
/// wrote and was typed, and its end if it has one.
pub async fn hand_off() -> Vec<crate::handoff::Exec> {
    let commands: Vec<Arc<Command>> = kept().values().cloned().collect();
    let mut handed = Vec::with_capacity(commands.len());
    for command in commands {
        let Some(name) = command.name.clone() else {
            continue;
        };
        let (giving, given) = tokio::sync::oneshot::channel();
        *command
            .handing
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(giving);
        let running = {
            let mut held = command.held();
            if let Some(holder) = held.holder.take() {
                holder.typing.abort();
                held.unheld_from = Some(holder.sent.max(held.unheld_from.unwrap_or(0)));
            }
            held.ended.is_none() && !held.lost
        };
        command.changed.notify_waiters();
        command.hand.notify_one();
        let io = match running {
            true => given_or_ended(&command, given).await,
            false => None,
        };
        if running && io.is_none() && command.held().ended.is_none() {
            tracing::warn!(exec = %name, "a kept command's session neither gave back its descriptors nor ended in time; the next library tells its join it is lost");
        }
        // Every field is named: one added to a command or what is held of
        // it is handed below, or said here not to be.
        let Command {
            name: _,
            held,
            changed: _,
            input: _,
            handing: _,
            hand: _,
            pids,
            // Come down to `read` by the session before it handed.
            typed_in: _,
            // The next library has it from `ended`.
            exited: _,
            // The next library orders what was handed before all it keeps.
            ended_order: _,
        } = &*command;
        let held = held.lock().unwrap_or_else(PoisonError::into_inner);
        let Held {
            holder: _,
            tail,
            tail_bytes: _,
            // Each piece is older than all the next library keeps.
            tail_order: _,
            tail_from,
            wrote,
            unheld_from,
            read,
            ended,
            // Handed as it came: no descriptors and no end.
            lost: _,
            next: _,
        } = &*held;
        let (pid, reporter) = pids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or((0, 0));
        handed.push(crate::handoff::Exec {
            name,
            pid,
            reporter,
            input: io.as_ref().and_then(|io| io.input),
            output: io.as_ref().and_then(|io| io.output),
            errors: io.as_ref().and_then(|io| io.errors),
            terminal: io.as_ref().and_then(|io| io.terminal),
            report: io.as_ref().map(|io| io.report),
            tail: tail.iter().cloned().collect(),
            tail_from: *tail_from,
            wrote: *wrote,
            read: *read,
            unheld_from: *unheld_from,
            ended: ended.clone(),
            timeout_left: io
                .as_ref()
                .and_then(|io| io.timeout_left)
                .map(|left| left.as_secs_f64()),
        });
    }
    handed
}

/// Waits, for at most [`HANDING`], for a kept command's session to give back
/// its descriptors, or for the command's end (a session that was draining
/// what it wrote last, or whose descriptors could not be copied).
async fn given_or_ended(
    command: &Command,
    given: tokio::sync::oneshot::Receiver<HandedIo>,
) -> Option<HandedIo> {
    let until = tokio::time::Instant::now() + HANDING;
    tokio::pin!(given);
    loop {
        let changed = command.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if command.held().ended.is_some() {
            return None;
        }
        tokio::select! {
            io = &mut given => return io.ok(),
            () = &mut changed => {}
            () = tokio::time::sleep_until(until) => return None,
        }
    }
}

/// Takes the kept commands the library before handed: each kept again under
/// its name, a running one followed on the descriptors it handed, as if this
/// library had started it, with nobody holding it until a join.
pub fn take_up(execs: Vec<crate::handoff::Exec>) {
    use std::os::fd::FromRawFd;
    for exec in execs {
        // SAFETY: the library before handed these descriptors, open and its
        // own, to this one alone.
        let own = |fd: Option<i32>| fd.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
        let (report, terminal, input, output, errors) = (
            own(exec.report),
            own(exec.terminal),
            own(exec.input),
            own(exec.output),
            own(exec.errors),
        );
        // A running one is followed on what it handed; one handed with
        // nothing to follow it by, or whose descriptors cannot be taken, is
        // lost: its first join is told so.
        let followed = match (exec.ended.is_none(), report) {
            (false, _) => None,
            (true, None) => {
                tracing::warn!(exec = %exec.name, "a kept command was handed with nothing to follow it by; its join is told it is lost");
                None
            }
            (true, Some(report)) => {
                let taken = (|| -> std::io::Result<Io> {
                    Ok(match terminal {
                        Some(terminal) => Io::Terminal(Arc::new(channel::own(terminal)?)),
                        None => Io::Pipes {
                            input: input.map(channel::own).transpose()?,
                            output: channel::own(output.ok_or_else(missing)?)?,
                            errors: channel::own(errors.ok_or_else(missing)?)?,
                        },
                    })
                })();
                match taken {
                    Ok(io) => Some((io, report)),
                    Err(error) => {
                        tracing::warn!(exec = %exec.name, %error, "a kept command handed by the library before cannot be followed; its join is told it is lost");
                        None
                    }
                }
            }
        };
        let lost = exec.ended.is_none() && followed.is_none();
        let tail_bytes = exec.tail.iter().map(size_of).sum();
        // What came before this library is older than all it keeps.
        let tail_order = exec.tail.iter().map(|_| 0).collect();
        let held = Held {
            holder: None,
            tail: exec.tail.into_iter().collect(),
            tail_order,
            tail_bytes,
            tail_from: exec.tail_from,
            wrote: exec.wrote,
            unheld_from: exec.unheld_from.or(Some(exec.wrote)),
            read: exec.read,
            ended: exec.ended.clone(),
            lost,
            next: 0,
        };
        let (input, typed) = mpsc::channel(64);
        let command = Arc::new(Command::new(Some(exec.name.clone()), input, held));
        let before = kept().insert(exec.name.clone(), Arc::clone(&command));
        if let Some(before) = before {
            before.let_go();
        }
        let Some((io, report)) = followed else {
            let forgetting = Arc::clone(&command);
            tokio::spawn(async move {
                tokio::time::sleep(FORGOTTEN_AFTER).await;
                forgetting.forget();
            });
            continue;
        };
        let joined = spawn::Joined {
            pid: exec.pid,
            reporter: exec.reporter,
            report,
        };
        let timeout = exec
            .timeout_left
            .and_then(|left| Duration::try_from_secs_f64(left).ok());
        tracing::info!(exec = %exec.name, pid = exec.pid, "a kept command is taken up from the library before");
        tokio::spawn(session(io, joined, typed, timeout, command, true));
    }
}

fn missing() -> std::io::Error {
    std::io::Error::other("a descriptor of the kept command was not handed")
}

async fn session(
    io: Io,
    joined: spawn::Joined,
    typed: mpsc::Receiver<Input>,
    timeout: Option<Duration>,
    command: Arc<Command>,
    keep: bool,
) {
    const GONE_GRACE: Duration = Duration::from_secs(3);
    let pid = joined.pid;
    *command.pids.lock().unwrap_or_else(PoisonError::into_inner) = Some((pid, joined.reporter));
    let named = command.name.is_some();
    // A kept command's own copies of its descriptors, which a hand-off gives
    // to the next library: those its tasks hold close with them, these do
    // not, so its input never reads an end and its output is never cut.
    let copies = match named {
        true => match Copies::of(&io, &joined.report) {
            Ok(copies) => Some(copies),
            Err(error) => {
                tracing::warn!(%error, "a kept command's descriptors cannot be copied; it is not handed to the next library");
                None
            }
        },
        false => None,
    };
    let ends_at = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let report = match channel::own(joined.report) {
        Ok(report) => report,
        Err(error) => {
            tracing::error!(%error, "cannot follow the command");
            return;
        }
    };
    let (input, output, errors, terminal) = match io {
        Io::Pipes {
            input,
            output,
            errors,
        } => (input, Arc::new(output), Some(errors), None),
        Io::Terminal(terminal) => (None, Arc::clone(&terminal), None, Some(terminal)),
    };
    let input_copy = copies
        .as_ref()
        .map_or_else(InputCopy::default, |copies| Arc::clone(&copies.input));
    let typing = tokio::spawn(type_in(
        pid,
        (input, input_copy),
        terminal,
        typed,
        keep,
        Arc::clone(&command),
    ));
    let mut typing = typing;
    let deadline = async {
        match timeout {
            Some(timeout) => tokio::time::sleep(timeout).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(deadline);
    let (mut output_open, mut errors_open) = (true, errors.is_some());
    let mut output_buffer = vec![0u8; CHUNK];
    let mut errors_buffer = vec![0u8; CHUNK];
    let mut status = [0u8; 4];
    let mut killed = false;
    let mut gone: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let ended = loop {
        tokio::select! {
            () = command.caller_gone(), if gone.is_none() && !keep => {
                tracing::info!(pid, "the caller of a command run inside went away; it is asked to end");
                signal(pid, Signal::Term);
                gone = Some(Box::pin(tokio::time::sleep(GONE_GRACE)));
            }
            () = async { match gone.as_mut() { Some(grace) => grace.as_mut().await, None => std::future::pending().await } }, if gone.is_some() && !killed => {
                killed = true;
                signal(pid, Signal::Kill);
            }
            read = read_some(&output, &mut output_buffer), if output_open => match read {
                0 => output_open = false,
                read => {
                    let bytes = output_buffer.get(..read).unwrap_or_default().to_vec();
                    if !command.deliver(written(written::Written::Output(bytes))).await && !keep {
                        signal(pid, Signal::Kill);
                    }
                }
            },
            read = async { match &errors { Some(errors) => read_some(errors, &mut errors_buffer).await, None => 0 } }, if errors_open => match read {
                0 => errors_open = false,
                read => {
                    let bytes = errors_buffer.get(..read).unwrap_or_default().to_vec();
                    if !command.deliver(written(written::Written::Errors(bytes))).await && !keep {
                        signal(pid, Signal::Kill);
                    }
                }
            },
            read = channel::read_exact(&report, &mut status) => break match read {
                Ok(()) => Ending::of(i32::from_le_bytes(status)),
                Err(_) => Ending::Signal(libc::SIGKILL),
            },
            () = &mut deadline, if !killed => {
                killed = true;
                signal(pid, Signal::Kill);
            }
            // The library hands off: what the command writes from now on
            // stays in its pipes for the next library, which this one's
            // copies of them are given to.
            () = command.hand.notified(), if copies.is_some() => {
                // What was typed and queued goes on the input first, for a
                // while: what is still not written then is typed again
                // from what the next library says was read.
                let typed_by = tokio::time::Instant::now() + TYPED_WITHIN;
                let _ = tokio::time::timeout_at(typed_by, command.input.send(Input::Handing)).await;
                if tokio::time::timeout_at(typed_by, &mut typing).await.is_err() {
                    typing.abort();
                }
                command.held().read = command.typed_in.load(std::sync::atomic::Ordering::Relaxed);
                let handing = command
                    .handing
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if let (Some(handing), Some(copies)) = (handing, copies) {
                    let timeout_left = ends_at
                        .filter(|_| !killed)
                        .map(|at| at.saturating_duration_since(tokio::time::Instant::now()));
                    let _ = handing.send(copies.handed(timeout_left));
                }
                return;
            }
        }
    };
    let drains = [
        (Some(&*output), output_open, true),
        (errors.as_ref(), errors_open, false),
    ];
    for (from, open, is_output) in drains {
        let Some(from) = from.filter(|_| open) else {
            continue;
        };
        let mut buffer = vec![0u8; CHUNK];
        while let Ok(read) = tokio::time::timeout(DRAIN, read_some(from, &mut buffer)).await {
            if read == 0 {
                break;
            }
            let bytes = buffer.get(..read).unwrap_or_default().to_vec();
            let said = match is_output {
                true => written::Written::Output(bytes),
                false => written::Written::Errors(bytes),
            };
            if !command.deliver(written(said)).await && !named {
                break;
            }
        }
    }
    typing.abort();
    command.finish(ending(ended)).await;
}

#[cfg(test)]
mod tests {
    use std::os::fd::IntoRawFd;

    use super::*;

    fn lost(name: &str) -> bool {
        kept().get(name).is_some_and(|command| command.held().lost)
    }

    /// The library before had nothing to follow a running command by (its
    /// descriptors could not be copied, or its session gave none in time).
    #[tokio::test]
    async fn a_running_kept_command_handed_with_nothing_to_follow_it_by_is_kept_lost() {
        take_up(vec![crate::handoff::Exec {
            name: "handed-bare".to_owned(),
            pid: 1,
            ..crate::handoff::Exec::default()
        }]);
        assert!(lost("handed-bare"));
    }

    /// The descriptors handed cannot be followed here (a regular file is no
    /// terminal init can wait on).
    #[tokio::test]
    async fn a_running_kept_command_whose_descriptors_cannot_be_taken_is_kept_lost() {
        let (report, _writer) = nix::unistd::pipe().expect("a pipe");
        let file = std::fs::File::open(std::env::current_exe().expect("the test's own file"))
            .expect("a regular file");
        take_up(vec![crate::handoff::Exec {
            name: "handed-unfollowable".to_owned(),
            pid: 1,
            report: Some(report.into_raw_fd()),
            terminal: Some(file.into_raw_fd()),
            ..crate::handoff::Exec::default()
        }]);
        assert!(lost("handed-unfollowable"));
    }
}
