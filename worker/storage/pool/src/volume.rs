use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::Target;
use crate::class::{Class, Queues};
use crate::command::{Command, Done, Job, Op, Session, Work, completions, lock};
use crate::controller::Controller;
use crate::error::{Fault, PoolError};
use crate::link::{Link, Outcome};
use crate::path::{Access, Paths, Turned};
use crate::pdu::{AnaState, NamespaceIdentity};

pub(crate) const QUEUES: u16 = 2;
pub(crate) const DEPTH: u16 = 32;
pub(crate) const LARGEST_COMMAND: u64 = 1 << 20;
pub(crate) const ATTEMPTS: u32 = 5;
pub(crate) const KATO: Duration = Duration::from_secs(30);
const KEEP_ALIVE_EVERY: Duration = Duration::from_millis(2500);
const TICK: Duration = Duration::from_millis(50);
const QUEUE_FAILURES: u32 = 3;
const BACKOFF_FIRST: Duration = Duration::from_millis(100);
const BACKOFF_MOST: Duration = Duration::from_secs(5);
const ZEROES_MOST_BLOCKS: u64 = 1 << 16;
const COMPLETION_THREADS: usize = 4;
/// How often a path without the volume attached is looked at again, besides
/// whenever any path's state changes.
const LOOK_AGAIN: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug)]
pub(crate) struct Namespace {
    pub nsid: u32,
    pub nguid: [u8; 16],
    pub shift: u8,
    pub size: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Zeroes {
    Command { largest: u64 },
    Written,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    pub transfer: u64,
    pub zeroes: Zeroes,
}

impl Limits {
    pub fn of(controllers: &[&Controller], shift: u8) -> Self {
        let block = 1u64 << shift;
        let floor = |n: u64| (n / block * block).max(block);
        let transfer = controllers
            .iter()
            .filter_map(|c| c.largest_transfer())
            .fold(LARGEST_COMMAND, u64::min);
        let zeroes = match controllers.iter().all(|c| c.identity.writes_zeroes()) {
            true => Zeroes::Command {
                largest: floor(
                    controllers
                        .iter()
                        .map(|c| c.largest_zeroes().unwrap_or(LARGEST_COMMAND))
                        .fold(ZEROES_MOST_BLOCKS << shift, u64::min),
                ),
            },
            false => Zeroes::Written,
        };
        Self {
            transfer: floor(transfer),
            zeroes,
        }
    }

    /// Whether a command cut by these limits is one `controller` takes.
    pub fn allow(&self, controller: &Controller, shift: u8) -> bool {
        let its = Self::of(&[controller], shift);
        its.transfer >= self.transfer
            && match (self.zeroes, its.zeroes) {
                (Zeroes::Written, _) => true,
                (Zeroes::Command { largest }, Zeroes::Command { largest: its }) => its >= largest,
                (Zeroes::Command { .. }, Zeroes::Written) => false,
            }
    }
}

/// How one controller reads what its path is to the volume: the log's header
/// with each keep-alive; the namespace's group again and its state when the
/// header's count moves; and the namespace itself, where it is not attached, at
/// a slower pace.
pub(crate) struct Reader {
    pub path: usize,
    nsid: u32,
    nguid: [u8; 16],
    group: Option<u32>,
    change: Option<u64>,
    group_change: Option<u64>,
    last: Option<Access>,
    look_at: Instant,
    seen: u64,
}

/// What one read found the path to be. `turned` when the path changed since
/// the last read as far as the target can tell: the volume's group, or its
/// state, or (on a target that keeps one) the group's own change count, which
/// moves too when the path stopped serving and served again in between.
/// `own_count` when this read shows the target keeps a count per group: the
/// group's count differs from the log's own. A log holding no other group
/// makes either count tell of this volume alone, for that reading only.
pub(crate) struct Read {
    pub access: Access,
    pub turned: bool,
    pub own_count: bool,
}

impl Reader {
    pub fn new(path: usize, namespace: &Namespace, found: Option<&NamespaceIdentity>) -> Self {
        Self {
            path,
            nsid: namespace.nsid,
            nguid: namespace.nguid,
            group: found
                .filter(|f| f.nsid == namespace.nsid && f.nguid == namespace.nguid)
                .map(|f| f.ana_group),
            change: None,
            group_change: None,
            last: None,
            look_at: Instant::now(),
            seen: 0,
        }
    }

    /// Looks for the namespace itself again at the next read.
    pub fn relook(&mut self) {
        self.group = None;
        self.look_at = Instant::now();
    }

    /// Whether the volume is attached to `c` now; its identity if so.
    fn attached(&mut self, c: &mut Controller) -> Result<Option<NamespaceIdentity>, Fault> {
        let found = c.namespace(self.nsid)?;
        Ok((found.nguid == self.nguid).then_some(found))
    }

    /// What the path is to the volume, when that may have changed since the
    /// last read: always when `forced`; otherwise when the log's count moved,
    /// or, for a path without the volume, after [`LOOK_AGAIN`] or a change of
    /// any path (`changes`). Each time the count moves the namespace's group
    /// is read again, as a target may move a namespace to another group. A
    /// group's own count tells a change only when `own_counts` (the target
    /// was seen to keep one per group) or this read shows it does.
    pub fn read(
        &mut self,
        c: &mut Controller,
        forced: bool,
        changes: u64,
        own_counts: bool,
    ) -> Result<Option<Read>, Fault> {
        let read = self.read_once(c, forced, changes, own_counts)?;
        if let Some(read) = &read {
            self.last = Some(read.access);
        }
        Ok(read)
    }

    fn read_once(
        &mut self,
        c: &mut Controller,
        forced: bool,
        changes: u64,
        own_counts: bool,
    ) -> Result<Option<Read>, Fault> {
        let (change, described) = c.ana_change()?;
        let first = self.change.is_none();
        let moved = self.change != Some(change);
        let now = Instant::now();
        let look = self.group.is_none() && (now >= self.look_at || changes != self.seen);
        if !(forced || moved || look) {
            return Ok(None);
        }
        let was = self.group;
        let Some(found) = self.attached(c)? else {
            self.group = None;
            self.group_change = None;
            self.change = Some(change);
            self.look_at = now + LOOK_AGAIN;
            self.seen = changes;
            return Ok(Some(Read {
                access: Access::Unattached,
                turned: was.is_some(),
                own_count: false,
            }));
        };
        let group = found.ana_group;
        self.group = Some(group);
        if group == 0 {
            self.change = Some(change);
            self.group_change = None;
            return Ok(Some(Read {
                access: Access::Ana(AnaState::Optimized),
                turned: !first && was != Some(0),
                own_count: false,
            }));
        }
        let log = c.ana_groups(described)?;
        self.change = Some(log.change);
        let Some(described) = log.group(group) else {
            self.group = None;
            self.group_change = None;
            self.look_at = now + LOOK_AGAIN;
            self.seen = changes;
            return Ok(Some(Read {
                access: Access::Unattached,
                turned: true,
                own_count: false,
            }));
        };
        let access = Access::Ana(described.state);
        let own_count = described.change != 0 && described.change != log.change;
        let alone = described.change != 0 && log.groups.len() == 1;
        let changed = match own_counts || own_count || alone {
            true => self.group_change != Some(described.change),
            false => self.last != Some(access),
        };
        let turned = !first && (was != Some(group) || changed);
        self.group_change = (described.change != 0).then_some(described.change);
        Ok(Some(Read {
            access,
            turned,
            own_count,
        }))
    }
}

struct Lane {
    link: RwLock<Option<Arc<Link>>>,
}

impl Lane {
    fn get(&self) -> Option<Arc<Link>> {
        self.link
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn set(&self, link: Option<Arc<Link>>) -> Option<Arc<Link>> {
        std::mem::replace(
            &mut *self
                .link
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            link,
        )
    }
}

#[derive(Default)]
struct Wake {
    pending: Mutex<bool>,
    signal: Condvar,
}

impl Wake {
    fn notify(&self) {
        *lock(&self.pending) = true;
        self.signal.notify_one();
    }

    fn wait(&self, at_most: Duration) {
        let pending = lock(&self.pending);
        let (mut pending, _) = self
            .signal
            .wait_timeout_while(pending, at_most, |p| !*p)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *pending = false;
    }
}

enum Placed {
    Sent,
    Full(Command),
    Failed(Command, PoolError),
}

pub(crate) struct Shared {
    pub target: Target,
    pub timeout: Duration,
    pub namespace: Namespace,
    size: AtomicU64,
    asked: Mutex<Vec<mpsc::Sender<Result<u64, Fault>>>>,
    pub limits: Limits,
    pub zeroes: Bytes,
    pub completions: mpsc::Sender<Job>,
    lanes: Vec<Lane>,
    next: AtomicUsize,
    backlog: Mutex<Queues<Command>>,
    freed: AtomicU64,
    dirty: Mutex<Vec<Arc<Session>>>,
    /// Run once, by a test, between a session's soiling and its being put
    /// among the dirty ones.
    #[cfg(test)]
    pub between_soil_and_dirty: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The flushes whose Flushes are out, in the order they were asked.
    flights: Mutex<Vec<Arc<Flight>>>,
    closing: AtomicBool,
    wakes: Vec<Wake>,
    sessions: AtomicU64,
    pub paths: Paths,
    path_wakes: Vec<Wake>,
    /// Wakes the drainer, which places what waits in the backlog: a thread
    /// of its own, so that no check of the watch's waits on a send.
    drains: Wake,
    /// Holds, for a test, a drain on the watch's or the drainer's thread, as
    /// a send that the target does not take holds it.
    #[cfg(test)]
    pub drain_held: AtomicBool,
    /// Run once, by a test, in a drain that passed a Flush over, between its
    /// placing and its putting that Flush back.
    #[cfg(test)]
    pub before_put_back: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Holds, for a test, the watch's dropping of connections with an
    /// overdue command, so that a send's own bound ends one first.
    #[cfg(test)]
    pub overdue_held: AtomicBool,
    #[cfg(test)]
    pub after_a_failed_send: crate::link::AfterAFailedSend,
    refusing_said: AtomicBool,
    log_refused: AtomicBool,
}

pub(crate) struct Up {
    controller: Controller,
    reader: Reader,
    session: Arc<Session>,
    path: usize,
    keep_alive_at: Instant,
    read_at: Instant,
    since: Instant,
    failures: u32,
}

/// A controller held on a path only to read what the path is to the volume.
pub(crate) struct Held {
    pub controller: Controller,
    pub reader: Reader,
}

enum State {
    Down {
        attempt: u32,
        at: Instant,
        path: usize,
    },
    Up(Box<Up>),
}

fn backoff(attempt: u32) -> Duration {
    BACKOFF_FIRST
        .saturating_mul(1u32 << attempt.min(16))
        .min(BACKOFF_MOST)
}

impl Shared {
    pub fn new(
        target: Target,
        timeout: Duration,
        namespace: Namespace,
        limits: Limits,
        controllers: usize,
        paths: Paths,
    ) -> std::io::Result<Arc<Self>> {
        let zeroes = match limits.zeroes {
            Zeroes::Written => Bytes::from(vec![0u8; limits.transfer as usize]),
            Zeroes::Command { .. } => Bytes::new(),
        };
        Ok(Arc::new(Self {
            target,
            timeout,
            size: AtomicU64::new(namespace.size),
            asked: Mutex::new(Vec::new()),
            namespace,
            limits,
            zeroes,
            completions: completions(controllers.max(COMPLETION_THREADS))?,
            lanes: (0..controllers * usize::from(QUEUES))
                .map(|_| Lane {
                    link: RwLock::new(None),
                })
                .collect(),
            next: AtomicUsize::new(0),
            backlog: Mutex::new(Queues::default()),
            freed: AtomicU64::new(0),
            dirty: Mutex::new(Vec::new()),
            #[cfg(test)]
            between_soil_and_dirty: Mutex::new(None),
            flights: Mutex::new(Vec::new()),
            closing: AtomicBool::new(false),
            wakes: (0..controllers).map(|_| Wake::default()).collect(),
            sessions: AtomicU64::new(0),
            path_wakes: (0..paths.len()).map(|_| Wake::default()).collect(),
            drains: Wake::default(),
            #[cfg(test)]
            drain_held: AtomicBool::new(false),
            #[cfg(test)]
            before_put_back: Mutex::new(None),
            #[cfg(test)]
            overdue_held: AtomicBool::new(false),
            #[cfg(test)]
            after_a_failed_send: Arc::default(),
            paths,
            refusing_said: AtomicBool::new(false),
            log_refused: AtomicBool::new(false),
        }))
    }

    pub fn is_closing(&self) -> bool {
        self.closing.load(Ordering::SeqCst)
    }

    fn lanes_of(controller: usize) -> Range<usize> {
        let q = usize::from(QUEUES);
        controller * q..controller * q + q
    }

    pub fn wake(&self, controller: usize) {
        if let Some(w) = self.wakes.get(controller) {
            w.notify();
        }
    }

    pub fn dispatch(&self, command: Command) {
        if self.is_closing() {
            return self.fail(command, PoolError::Closed);
        }
        let behind = {
            let backlog = lock(&self.backlog);
            match command.class {
                Class::Waited => backlog.waits(Class::Waited),
                Class::Background => !backlog.is_empty(),
            }
        };
        if behind {
            lock(&self.backlog).push_back(command.class, command);
            return self.drain();
        }
        match self.place(command) {
            Placed::Sent => {}
            Placed::Failed(command, error) => self.fail(command, error),
            Placed::Full(command) => {
                lock(&self.backlog).push_back(command.class, command);
                self.drain();
            }
        }
    }

    fn place(&self, mut command: Command) -> Placed {
        let (range, session) = match &command.work {
            Work::Flush { session } if !session.is_alive() => {
                return Placed::Failed(command, PoolError::Unflushed);
            }
            Work::Flush { session } => (Self::lanes_of(session.controller), Some(session.id)),
            _ => (0..self.lanes.len(), None),
        };
        let n = range.len();
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        for i in 0..n {
            let lane = &self.lanes[range.start + (start + i) % n];
            let Some(link) = lane.get() else { continue };
            if session.is_some_and(|id| id != link.session.id) {
                continue;
            }
            if session.is_none()
                && (!self.paths.serves(link.session.at) || !link.session.is_alive())
            {
                continue;
            }
            match link.try_send(command) {
                Ok(()) => return Placed::Sent,
                Err(back) => command = back,
            }
        }
        Placed::Full(command)
    }

    /// Places what waits in the backlog, in its order, until a command does
    /// not fit. A Flush that only its own controller may carry, and that
    /// controller full or being reached again, is passed over and kept first
    /// for it: nothing another controller can carry waits behind it.
    pub fn drain(&self) {
        #[cfg(test)]
        self.held_for_a_test();
        let mut passed: Vec<(Class, Command)> = Vec::new();
        loop {
            let seen = self.freed.load(Ordering::SeqCst);
            let Some((class, command, turn)) = lock(&self.backlog).pop_turn() else {
                break;
            };
            if self.is_closing() {
                self.fail(command, PoolError::Closed);
                continue;
            }
            match self.place(command) {
                Placed::Sent => {}
                Placed::Failed(command, error) => self.fail(command, error),
                Placed::Full(command) if matches!(command.work, Work::Flush { .. }) => {
                    passed.push((class, command));
                }
                Placed::Full(command) => {
                    lock(&self.backlog).put_back(command.class, command, turn);
                    if self.freed.load(Ordering::SeqCst) == seen {
                        break;
                    }
                }
            }
        }
        if passed.is_empty() {
            return;
        }
        #[cfg(test)]
        {
            let pause = lock(&self.before_put_back).take();
            if let Some(pause) = pause {
                pause();
            }
        }
        // Back first in the backlog while the volume is open. Closing, they
        // are failed as Closed: a close sets `closing` before its own drain
        // takes this lock, so it either finds them there or they are failed
        // here, and none is left unanswered.
        let closed: Vec<Command> = {
            let mut backlog = lock(&self.backlog);
            match self.is_closing() {
                true => passed.into_iter().map(|(_, command)| command).collect(),
                false => {
                    for (class, command) in passed.into_iter().rev() {
                        backlog.push_front(class, command);
                    }
                    Vec::new()
                }
            }
        };
        for command in closed {
            self.fail(command, PoolError::Closed);
        }
    }

    #[cfg(test)]
    fn held_for_a_test(&self) {
        let placer = thread::current()
            .name()
            .is_some_and(|name| name == "virtax-pool-watch" || name == "virtax-pool-drain");
        while placer && self.drain_held.load(Ordering::SeqCst) && !self.is_closing() {
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Places what waits in the backlog at every tick, and at once when woken
    /// (a close).
    fn drainer(self: Arc<Self>) {
        while !self.is_closing() {
            self.drains.wait(TICK);
            self.drain();
        }
        self.drain();
    }

    fn fail(&self, command: Command, error: PoolError) {
        if let Work::Flush { session } = &command.work
            && !matches!(error, PoolError::Unflushed)
        {
            self.soil(session);
        }
        command.op.settle(command.index, Err(error));
    }

    /// Says `session` answered a write: it is among the dirty ones before
    /// the write is answered. The soiling and the putting are one step under
    /// the dirty lock, which a flush's taking of the dirty ones holds too: a
    /// flush asked after the write is answered always finds the session, or
    /// joins the flight of one that took it.
    fn soil(&self, session: &Arc<Session>) {
        let mut dirty = lock(&self.dirty);
        if session.soil() {
            #[cfg(test)]
            self.paused_between_soil_and_dirty();
            dirty.push(session.clone());
        }
    }

    #[cfg(test)]
    fn paused_between_soil_and_dirty(&self) {
        let pause = lock(&self.between_soil_and_dirty).take();
        if let Some(pause) = pause {
            pause();
        }
    }

    pub fn settle(&self, command: Command, outcome: Outcome, session: &Arc<Session>) {
        self.freed.fetch_add(1, Ordering::SeqCst);
        let retry = |command: Command, error: PoolError| {
            let mut command = command;
            command.attempts += 1;
            match command.attempts < ATTEMPTS {
                true => self.dispatch(command),
                false => self.fail(command, error),
            }
        };
        match outcome {
            Outcome::Done => {
                if command.first_refused.is_some() {
                    self.refusing_said.store(false, Ordering::SeqCst);
                }
                if command.work.writes() {
                    self.soil(session);
                }
                let (op, index, piece) = command.into_piece();
                op.settle(index, Ok(piece));
            }
            Outcome::Refused(status)
                if self.paths.ana && (status.ana().is_some() || status.is_invalid_namespace()) =>
            {
                let access = status.ana().map_or(Access::Unattached, Access::Ana);
                self.refused_for_path(session, access);
                let mut command = command;
                let first = *command.first_refused.get_or_insert_with(Instant::now);
                let refused_for = first.elapsed();
                if refused_for > self.paths.transition {
                    if !self.refusing_said.swap(true, Ordering::SeqCst) {
                        tracing::warn!(%status, path = %session.path, refused_for = ?refused_for, transition = ?self.paths.transition, "the target has refused a pool command for its path's sake for longer than it says a change takes; the command fails");
                    }
                    return self.fail(command, PoolError::Unavailable(refused_for));
                }
                tracing::debug!(%status, path = %session.path, "pool command refused for its path's sake, sending it again");
                self.resend(command);
            }
            Outcome::Refused(status) if status.do_not_retry() => {
                self.fail(command, PoolError::Refused(status));
            }
            Outcome::Refused(status) => {
                tracing::debug!(%status, attempt = command.attempts, "pool command refused, retrying");
                retry(command, PoolError::Refused(status));
            }
            Outcome::Broken(Fault::Closing) => self.fail(command, PoolError::Closed),
            Outcome::Broken(Fault::NotServed(_)) => self.resend(command),
            Outcome::Broken(Fault::Stalled) => {
                retry(command, PoolError::TimedOut(self.timeout));
            }
            Outcome::Broken(fault) => retry(command, PoolError::Lost(fault)),
        }
    }

    /// Sends a command again without counting a try, ahead of the rest of its
    /// class.
    fn resend(&self, command: Command) {
        if self.is_closing() {
            return self.fail(command, PoolError::Closed);
        }
        lock(&self.backlog).push_again(command.class, command);
        self.drain();
    }

    /// Takes what a refusal for a path's sake says of the path, and has the
    /// path read again at once: for its namespace itself too, when the
    /// namespace was not there.
    fn refused_for_path(&self, session: &Arc<Session>, access: Access) {
        let path = session.at;
        if access == Access::Unattached {
            self.paths.relook[path].store(true, Ordering::SeqCst);
        }
        self.take(path, access, self.paths.ticket());
        self.paths.reread[path].store(true, Ordering::SeqCst);
        self.wake_path(path);
    }

    /// Ends the sessions of every connection on `path`, so that what they
    /// took and did not flush is written again.
    fn end_sessions(&self, path: usize) {
        for lane in &self.lanes {
            if let Some(link) = lane.get()
                && link.session.at == path
            {
                link.session.end();
                self.wake(link.session.controller);
            }
        }
    }

    /// Wakes whatever reads `path`: its I/O controllers and its watcher.
    fn wake_path(&self, path: usize) {
        for lane in &self.lanes {
            if let Some(link) = lane.get()
                && link.session.at == path
            {
                self.wake(link.session.controller);
            }
        }
        if let Some(w) = self.path_wakes.get(path) {
            w.notify();
        }
    }

    /// Takes what the target said `path` is to the volume, logs a change once,
    /// and ends the sessions of every path that stopped serving with it, so
    /// that what they took and did not flush is written again.
    pub fn take(&self, path: usize, access: Access, ticket: u64) -> Option<Turned> {
        let turned = self.paths.observe(path, access, ticket)?;
        let address = self.target.paths[path];
        match access {
            Access::Ana(AnaState::PersistentLoss) | Access::Disagrees => {
                tracing::warn!(nsid = self.namespace.nsid, path = %address, from = %turned.was, to = %access, "a path of the pool volume changed");
            }
            _ => {
                tracing::info!(nsid = self.namespace.nsid, path = %address, from = %turned.was, to = %access, "a path of the pool volume changed");
            }
        }
        if !turned.stopped.is_empty() {
            for other in (0..self.paths.len()).filter(|&p| p != path) {
                self.paths.reread[other].store(true, Ordering::SeqCst);
                self.wake_path(other);
            }
        }
        for &stopped in &turned.stopped {
            self.end_sessions(stopped);
        }
        for &started in &turned.started {
            if started != path {
                self.paths.reread[started].store(true, Ordering::SeqCst);
                self.wake_path(started);
            }
        }
        if !turned.started.is_empty() {
            for w in &self.wakes {
                w.notify();
            }
        }
        Some(turned)
    }

    /// Reads what `path` is to the volume through `c` and takes it. A path
    /// whose group changed since the last read has its sessions ended, as it
    /// may have stopped serving in between. A path about to serve, or one that
    /// started to, is asked for the volume's size and block first; one whose
    /// answers disagree with the volume's is not used.
    fn read_path(
        &self,
        reader: &mut Reader,
        c: &mut Controller,
        forced: bool,
    ) -> Result<(), Fault> {
        if !self.paths.ana {
            return Ok(());
        }
        let path = reader.path;
        if self.paths.relook[path].swap(false, Ordering::SeqCst) {
            reader.relook();
        }
        let forced = forced || self.paths.reread[path].swap(false, Ordering::SeqCst);
        let ticket = self.paths.ticket();
        let own_counts = self.paths.own_counts() == Some(true);
        if let Some(read) = reader.read(c, forced, self.paths.changes(), own_counts)? {
            self.counts_seen(read.own_count);
            let access = match read.access.may_serve() && !self.paths.serves(path) {
                true => self.verify(path, c)?.unwrap_or(read.access),
                false => read.access,
            };
            self.take(path, access, ticket);
            if read.turned && self.paths.serves(path) {
                tracing::info!(nsid = self.namespace.nsid, path = %self.target.paths[path], "a path of the pool volume changed between two reads; what it took and did not flush is written again");
                self.end_sessions(path);
            }
        }
        if self.paths.to_check(path)
            && let Some(refused) = self.verify(path, c)?
        {
            self.take(path, refused, self.paths.ticket());
        }
        Ok(())
    }

    /// Learns from a read whether the target keeps a change count per group,
    /// and says once which kind of target it is.
    fn counts_seen(&self, own: bool) {
        match self.paths.own_counts() {
            Some(true) => {}
            Some(false) if !own => {}
            _ => {
                self.paths.set_own_counts(own);
                match own {
                    true => tracing::info!(
                        nsid = self.namespace.nsid,
                        "the pool target keeps a change count for each ANA group: a path that stops serving and serves again between two readings is seen"
                    ),
                    false => tracing::info!(
                        nsid = self.namespace.nsid,
                        "the pool target keeps no change count of its own for each ANA group: a moved count has the path read again, and its sessions end only when the volume's group or state changes"
                    ),
                }
            }
        }
    }

    /// Asks `c` for the volume as a path that serves it must tell it: the
    /// same NGUID and block size, commands at least as large as the volume's.
    /// Takes its size; answers what the path is instead when it does not.
    fn verify(&self, path: usize, c: &mut Controller) -> Result<Option<Access>, Fault> {
        let found = c.namespace(self.namespace.nsid)?;
        let address = self.target.paths[path];
        Ok(match check_namespace(&self.namespace, &found) {
            Ok(()) if self.limits.allow(c, self.namespace.shift) => {
                self.grown(found.bytes());
                None
            }
            Ok(()) => {
                if self.paths.state(path) != Access::Disagrees {
                    tracing::warn!(path = %address, "a path of the pool volume takes smaller commands than the volume was connected with; it is not used");
                }
                Some(Access::Disagrees)
            }
            Err(Fault::NoNamespace) => Some(Access::Unattached),
            Err(fault) => {
                if self.paths.state(path) != Access::Disagrees {
                    tracing::warn!(path = %address, %fault, "a path of the pool volume tells it otherwise; it is not used");
                }
                Some(Access::Disagrees)
            }
        })
    }

    pub fn submit(&self, op: &Arc<Op>, works: Vec<Work>) {
        for (index, work) in works.into_iter().enumerate() {
            let class = match work {
                Work::Flush { .. } => Class::Waited,
                _ => crate::class::class(),
            };
            self.dispatch(Command {
                op: op.clone(),
                index,
                work,
                attempts: 0,
                class,
                first_refused: None,
            });
        }
    }

    /// Begins a flush: the Flushes it sends for what was written since the
    /// last, its own flight when it sends any, and the flights out before it.
    /// A write made before the flush may be in one of those, taken clean by an
    /// earlier flush whose Flush is not answered yet: the flush answers only
    /// once all of them have.
    pub fn begin_flush(&self) -> (Vec<Work>, Option<Arc<Flight>>, Vec<Arc<Flight>>) {
        let mut flights = lock(&self.flights);
        let before = flights.clone();
        let works = self.flush_works();
        let own = (!works.is_empty()).then(|| {
            let flight = Arc::new(Flight::default());
            flights.push(Arc::clone(&flight));
            flight
        });
        (works, own, before)
    }

    /// Ends `flight`, answered with `outcome`.
    pub fn end_flight(&self, flight: &Arc<Flight>, outcome: &Result<(), PoolError>) {
        lock(&self.flights).retain(|out| !Arc::ptr_eq(out, flight));
        flight.answer(outcome);
    }

    /// The Flushes for the sessions dirty now, each taken clean under the
    /// dirty lock: a write a session answers once this has taken it soils it
    /// anew, for the next flush.
    pub fn flush_works(&self) -> Vec<Work> {
        let mut dirty = lock(&self.dirty);
        std::mem::take(&mut *dirty)
            .into_iter()
            .map(|session| {
                session.clean();
                Work::Flush { session }
            })
            .collect()
    }

    #[cfg(test)]
    pub fn kill_lane(&self, lane: usize) -> bool {
        match self.lanes.get(lane).and_then(Lane::get) {
            Some(link) if !link.is_broken() => {
                link.kill(Fault::Closed);
                true
            }
            _ => false,
        }
    }

    /// How many connections are up on paths that serve the volume.
    pub fn lanes_serving(&self) -> usize {
        self.lanes
            .iter()
            .filter_map(Lane::get)
            .filter(|l| !l.is_broken() && self.paths.serves(l.session.at))
            .count()
    }

    pub fn lanes_up(&self) -> usize {
        self.lanes
            .iter()
            .filter_map(Lane::get)
            .filter(|l| !l.is_broken())
            .count()
    }

    pub fn close(&self) {
        self.closing.store(true, Ordering::SeqCst);
        for lane in &self.lanes {
            if let Some(link) = lane.get() {
                link.kill(Fault::Closing);
            }
        }
        for w in self.wakes.iter().chain(&self.path_wakes) {
            w.notify();
        }
        self.drains.notify();
        self.paths.stir();
        self.drain();
    }

    fn new_session(&self, index: usize, controller: &Controller, at: usize) -> Arc<Session> {
        Session::new(
            self.sessions.fetch_add(1, Ordering::Relaxed),
            index,
            controller.cntlid,
            controller.path(),
            at,
        )
    }

    /// Sets up an I/O controller on `path`. On a target with asymmetric access
    /// the path is read first, and one that does not serve is refused with
    /// [`Fault::NotServed`], its state taken.
    fn connect_controller(&self, path: usize) -> Result<(Controller, Reader), Fault> {
        let at = path % self.paths.len();
        let address = self.target.paths[at];
        let mut controller =
            Controller::connect(&self.target, address, KATO, self.timeout, QUEUES)?;
        let found = controller.namespace(self.namespace.nsid)?;
        let mut reader = Reader::new(at, &self.namespace, Some(&found));
        if !self.paths.ana {
            check_namespace(&self.namespace, &found)?;
            self.grown(found.bytes());
            return Ok((controller, reader));
        }
        self.read_or_keep(&mut reader, &mut controller, true)?;
        if self.paths.serves(at)
            && let Some(refused) = self.verify(at, &mut controller)?
        {
            self.take(at, refused, self.paths.ticket());
        }
        match self.paths.serves(at) {
            true => Ok((controller, reader)),
            false => Err(Fault::NotServed(self.paths.state(at))),
        }
    }

    /// Takes `path` as unreachable, on a target with asymmetric access: no
    /// controller is up on it and its watcher cannot set one up. It serves no
    /// more until a controller there reads it again. One controller lost on a
    /// path that answers starts again alone.
    fn unreachable(&self, path: usize, fault: &Fault) {
        if self.paths.ana && !matches!(fault, Fault::NotServed(_) | Fault::Closing) {
            self.take(path, Access::Unreachable, self.paths.ticket());
        }
    }

    /// Sets up a controller on `path` only to read what the path is to the
    /// volume.
    fn hold(&self, path: usize) -> Result<Held, Fault> {
        let address = self.target.paths[path];
        let mut controller =
            Controller::connect(&self.target, address, KATO, self.timeout, QUEUES)?;
        let found = controller.namespace(self.namespace.nsid)?;
        let mut reader = Reader::new(path, &self.namespace, Some(&found));
        self.read_or_keep(&mut reader, &mut controller, true)?;
        Ok(Held { controller, reader })
    }

    pub fn size(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    /// Takes a size the target gave for the namespace: a larger one from now
    /// on, a smaller one never.
    pub fn grown(&self, bytes: u64) -> u64 {
        let was = self.size.fetch_max(bytes, Ordering::AcqRel);
        if bytes > was {
            tracing::info!(
                nsid = self.namespace.nsid,
                from = was,
                to = bytes,
                "the pool volume is larger"
            );
        } else if bytes < was {
            tracing::error!(
                nsid = self.namespace.nsid,
                size = was,
                said = bytes,
                "the pool volume says it is smaller than it was; the larger size is kept"
            );
        }
        was.max(bytes)
    }

    /// Asks a controller that is up for the namespace's size again, and waits
    /// for its answer.
    pub fn refresh(&self) -> Result<u64, PoolError> {
        let (answer, answered) = mpsc::channel();
        lock(&self.asked).push(answer);
        for wake in &self.wakes {
            wake.notify();
        }
        match answered.recv_timeout(self.timeout) {
            Ok(Ok(size)) => Ok(size),
            Ok(Err(fault)) => Err(PoolError::Lost(fault)),
            Err(_) => Err(PoolError::Unavailable(self.timeout)),
        }
    }

    fn answer_asked(&self, up: &mut Up) -> Result<(), Fault> {
        if !self.paths.serves(up.path) {
            return Ok(());
        }
        let asked: Vec<_> = lock(&self.asked).drain(..).collect();
        if asked.is_empty() {
            return Ok(());
        }
        let found = up
            .controller
            .namespace(self.namespace.nsid)
            .and_then(|found| check_namespace(&self.namespace, &found).map(|()| found));
        let answer = found.as_ref().map(|found| self.grown(found.bytes()));
        for asking in asked {
            let _ = asking.send(answer.map_err(Clone::clone));
        }
        found.map(|_| ())
    }

    fn open_lane(self: &Arc<Self>, up: &Up, queue: u16) -> Result<(), Fault> {
        let lane = Self::lanes_of(up.session.controller).start + usize::from(queue);
        let depth = DEPTH.min(up.controller.depth());
        let wire = up
            .controller
            .io_queue(&self.target, queue + 1, depth, self.timeout)?;
        let link = Link::start(
            wire,
            up.session.clone(),
            lane,
            depth,
            up.controller.identity.in_capsule(),
            self,
        )?;
        if let Some(old) = self.lanes[lane].set(Some(link)) {
            old.kill(Fault::Closed);
        }
        if self.is_closing()
            && let Some(link) = self.lanes[lane].get()
        {
            link.kill(Fault::Closing);
        }
        tracing::debug!(lane, path = %up.session.path, controller = up.session.cntlid, "pool connection up");
        self.drain();
        Ok(())
    }

    fn adopt(
        self: &Arc<Self>,
        index: usize,
        path: usize,
        controller: Controller,
        reader: Reader,
    ) -> (Box<Up>, Option<Fault>) {
        let session = self.new_session(index, &controller, path);
        self.paths.hosted[path].fetch_add(1, Ordering::SeqCst);
        let mut up = Box::new(Up {
            controller,
            reader,
            session,
            path,
            keep_alive_at: Instant::now() + KEEP_ALIVE_EVERY,
            read_at: Instant::now(),
            since: Instant::now(),
            failures: 0,
        });
        let mut last = None;
        for queue in 0..up.controller.queues {
            if let Err(fault) = self.open_lane(&up, queue) {
                tracing::warn!(controller = index, queue, %fault, "pool queue did not connect");
                up.failures += 1;
                last = Some(fault);
            }
        }
        (up, last)
    }

    fn tend(self: &Arc<Self>, up: &mut Up) -> Result<(), Fault> {
        self.answer_asked(up)?;
        let now = Instant::now();
        let due = now >= up.keep_alive_at;
        if due {
            up.controller.keep_alive()?;
            up.keep_alive_at = now + KEEP_ALIVE_EVERY;
        }
        if self.to_read(up.path, due, up.read_at, now) {
            up.read_at = now;
            self.read_or_keep(&mut up.reader, &mut up.controller, false)?;
        }
        if !self.paths.serves(up.path) {
            return Ok(());
        }
        let lanes = Self::lanes_of(up.session.controller);
        for queue in 0..up.controller.queues {
            let lane = &self.lanes[lanes.start + usize::from(queue)];
            if lane.get().is_some_and(|l| !l.is_broken()) {
                continue;
            }
            match self.open_lane(up, queue) {
                Ok(()) => up.failures = 0,
                Err(fault) => {
                    up.failures += 1;
                    tracing::warn!(controller = up.session.controller, queue, %fault, failures = up.failures, "pool queue did not reconnect");
                    if up.failures >= QUEUE_FAILURES {
                        return Err(fault);
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads the path; a read the target refuses leaves the path as it was
    /// last known, to be read again, and keeps the controller: refusals of
    /// commands still correct it.
    fn read_or_keep(
        &self,
        reader: &mut Reader,
        c: &mut Controller,
        forced: bool,
    ) -> Result<(), Fault> {
        match self.read_path(reader, c, forced) {
            Err(fault @ Fault::Refused { .. }) => {
                if !self.log_refused.swap(true, Ordering::SeqCst) {
                    tracing::warn!(path = %self.target.paths[reader.path], %fault, "the target refuses to tell what a path is to the pool volume; it is kept as it was last known and asked again");
                }
                Ok(())
            }
            other => other,
        }
    }

    fn teardown(&self, up: &Up, why: &Fault) {
        up.session.end();
        self.paths.hosted[up.path].fetch_sub(1, Ordering::SeqCst);
        for lane in Self::lanes_of(up.session.controller) {
            if let Some(link) = self.lanes[lane].set(None) {
                link.kill(why.clone());
            }
        }
        self.wake_path(up.path);
        self.drain();
    }

    fn supervise(self: Arc<Self>, index: usize, mut state: State) {
        let mut restarts = 0u32;
        loop {
            if self.is_closing() {
                if let State::Up(mut up) = state {
                    self.teardown(&up, &Fault::Closing);
                    up.controller.shut_down();
                }
                return;
            }
            let now = Instant::now();
            state = match state {
                State::Down { attempt, at, path } if now < at => State::Down { attempt, at, path },
                State::Down { attempt, path, .. } => match self.paths.next(path) {
                    None => State::Down {
                        attempt,
                        at: now + TICK,
                        path,
                    },
                    Some(path) => match self.connect_controller(path) {
                        Ok((controller, reader)) => {
                            tracing::info!(controller = index, path = %controller.path(), cntlid = controller.cntlid, "pool controller up");
                            let at = reader.path;
                            State::Up(self.adopt(index, at, controller, reader).0)
                        }
                        Err(fault @ Fault::NotServed(_)) => {
                            tracing::debug!(controller = index, path = %self.target.paths[path % self.paths.len()], %fault, "pool controller looks for another path");
                            State::Down {
                                attempt,
                                at: now,
                                path: path + 1,
                            }
                        }
                        Err(fault) => {
                            tracing::warn!(controller = index, attempt, %fault, "pool controller did not come up");
                            self.hand_over(path % self.paths.len());
                            State::Down {
                                attempt: attempt + 1,
                                at: now + backoff(attempt),
                                path: path + 1,
                            }
                        }
                    },
                },
                State::Up(mut up) => match self.tend(&mut up) {
                    Ok(()) if self.paths.serves(up.path) && up.session.is_alive() => State::Up(up),
                    Ok(()) if self.paths.serves(up.path) => {
                        let fault = Fault::NotServed(self.paths.state(up.path));
                        let after = self.settle_after(&up, &mut restarts, Duration::ZERO);
                        tracing::info!(controller = index, path = %up.session.path, after = ?after, "pool controller starts again: its path stopped serving the volume for a moment, and what it took since its last flush is written again");
                        self.teardown(&up, &fault);
                        up.controller.shut_down();
                        State::Down {
                            attempt: 0,
                            at: now + after,
                            path: up.path,
                        }
                    }
                    Ok(()) => {
                        let fault = Fault::NotServed(self.paths.state(up.path));
                        tracing::info!(controller = index, path = %up.session.path, %fault, "pool controller leaves a path that no longer serves the volume");
                        self.paths.handover[up.path].store(true, Ordering::SeqCst);
                        self.teardown(&up, &fault);
                        up.controller.shut_down();
                        State::Down {
                            attempt: 0,
                            at: now,
                            path: up.path + 1,
                        }
                    }
                    Err(fault) => {
                        tracing::warn!(controller = index, path = %up.session.path, %fault, "pool controller lost");
                        self.teardown(&up, &fault);
                        State::Down {
                            attempt: 0,
                            at: now + BACKOFF_FIRST,
                            path: up.path + 1,
                        }
                    }
                },
            };
            self.wakes[index].wait(TICK);
        }
    }

    /// How long a controller that leaves its path or starts again waits first:
    /// not at all when it had been up a keep-alive or longer; otherwise longer
    /// each time, up to a tenth of the transition time, so that a target that
    /// keeps refusing while its log says the path serves is not met with a
    /// storm of connections.
    fn settle_after(&self, up: &Up, restarts: &mut u32, settled: Duration) -> Duration {
        if up.since.elapsed() >= KEEP_ALIVE_EVERY {
            *restarts = 0;
            return settled;
        }
        let after = backoff(*restarts).min(self.paths.unserved_every(KEEP_ALIVE_EVERY));
        *restarts += 1;
        after
    }

    /// Has `path`'s watcher take over at once.
    fn hand_over(&self, path: usize) {
        if self.paths.ana {
            self.paths.handover[path].store(true, Ordering::SeqCst);
            self.wake_path(path);
        }
    }

    /// Keeps a controller on `path` that reads what the path is to the volume
    /// while no I/O controller is up there, on a target with asymmetric access:
    /// at once when a controller hands the path over, a keep-alive after the
    /// last one was lost otherwise.
    fn keep_path(self: Arc<Self>, path: usize, mut held: Option<Held>) {
        let address = self.target.paths[path];
        let mut vacant: Option<Instant> = None;
        let mut attempt = 0u32;
        let mut next_try = Instant::now();
        let mut keep_alive_at = Instant::now() + KEEP_ALIVE_EVERY;
        let mut read_at = Instant::now();
        while !self.is_closing() {
            let now = Instant::now();
            let hosted = self.paths.hosted[path].load(Ordering::SeqCst) > 0;
            vacant = match (hosted, vacant) {
                (true, _) => None,
                (false, None) => Some(now),
                (false, since) => since,
            };
            let waits = held.is_none()
                && !self.paths.handover[path].load(Ordering::SeqCst)
                && vacant.is_some_and(|since| now < since + KEEP_ALIVE_EVERY);
            if hosted {
                if let Some(mut h) = held.take() {
                    h.controller.shut_down();
                }
            } else if waits {
            } else if let Some(h) = held.as_mut() {
                let due = now >= keep_alive_at;
                if self.to_read(path, due, read_at, now) {
                    read_at = now;
                    let read = match due {
                        true => h.controller.keep_alive(),
                        false => Ok(()),
                    }
                    .and_then(|()| self.read_or_keep(&mut h.reader, &mut h.controller, false));
                    if due {
                        keep_alive_at = now + KEEP_ALIVE_EVERY;
                    }
                    if let Err(fault) = read {
                        tracing::warn!(path = %address, %fault, "the pool controller watching a path was lost");
                        held = None;
                        next_try = now + BACKOFF_FIRST;
                    }
                }
            } else if now >= next_try {
                match self.hold(path) {
                    Ok(h) => {
                        self.paths.handover[path].store(false, Ordering::SeqCst);
                        held = Some(h);
                        attempt = 0;
                        keep_alive_at = now + KEEP_ALIVE_EVERY;
                    }
                    Err(fault) => {
                        match attempt {
                            0 => {
                                tracing::warn!(path = %address, %fault, "a path of the pool volume cannot be watched")
                            }
                            _ => {
                                tracing::debug!(path = %address, %fault, attempt, "a path of the pool volume cannot be watched")
                            }
                        }
                        self.unreachable(path, &fault);
                        let again = match self.paths.any_serves() {
                            true => backoff(attempt),
                            false => {
                                backoff(attempt).min(self.paths.unserved_every(KEEP_ALIVE_EVERY))
                            }
                        };
                        next_try = now + again;
                        attempt += 1;
                    }
                }
            }
            self.path_wakes[path].wait(TICK);
        }
        if let Some(mut h) = held {
            h.controller.shut_down();
        }
    }

    /// When the queued work fails for want of a path: once no connection on a
    /// serving path has been up for the timeout, or, while no path serves,
    /// once the target's transition time has passed too.
    fn deadline(&self, down_since: Instant) -> Instant {
        let plain = match self.paths.served_at() {
            Some(served) => down_since.max(served) + self.timeout,
            None => down_since + self.timeout,
        };
        match self.paths.unserved_since() {
            Some(unserved) => plain.max(unserved + self.paths.transition),
            None => plain,
        }
    }

    /// Whether a reader of `path` last read at `read_at` reads again now:
    /// with each keep-alive, at once after a refusal, and more often while
    /// no path serves.
    fn to_read(&self, path: usize, due: bool, read_at: Instant, now: Instant) -> bool {
        due || self.paths.reread[path].load(Ordering::SeqCst)
            || (self.paths.ana
                && !self.paths.any_serves()
                && now >= read_at + self.paths.unserved_every(KEEP_ALIVE_EVERY))
    }

    fn watch(self: Arc<Self>) {
        let mut down_since: Option<Instant> = None;
        while !self.is_closing() {
            thread::sleep(TICK);
            let now = Instant::now();
            let mut any = false;
            for lane in &self.lanes {
                let Some(link) = lane.get() else { continue };
                if link.is_broken() {
                    continue;
                }
                any |= self.paths.serves(link.session.at);
                #[cfg(test)]
                if self.overdue_held.load(Ordering::SeqCst) {
                    continue;
                }
                if link.overdue(now) {
                    tracing::warn!(lane = link.lane, path = %link.session.path, "pool command overdue, dropping its connection");
                    link.kill(Fault::Stalled);
                }
            }
            down_since = match (any, down_since) {
                (true, _) => None,
                (false, None) => Some(now),
                (false, Some(since)) => Some(since),
            };
            if let Some(since) = down_since
                && now >= self.deadline(since)
            {
                let waiting: Vec<Command> = lock(&self.backlog).take_all();
                let waited = match self.paths.unserved_since() {
                    Some(_) => now - since,
                    None => self.timeout,
                };
                for command in waiting {
                    self.fail(command, PoolError::Unavailable(waited));
                }
            }
        }
    }
}

/// Whether `got` is the namespace `want` names: the same NGUID and block size.
/// Its size may have grown since; [`Shared::grown`] takes that.
pub(crate) fn check_namespace(want: &Namespace, got: &NamespaceIdentity) -> Result<(), Fault> {
    if got.nguid != want.nguid {
        return Err(Fault::NoNamespace);
    }
    match got.block_shift == want.shift {
        true => Ok(()),
        false => Err(Fault::Mismatch {
            bytes: want.size,
            block: 1 << want.shift,
            got_bytes: got.bytes(),
            got_block: 1 << got.block_shift,
        }),
    }
}

/// Starts the volume's controllers: each of `controllers` up on its path or
/// to be tried on the next, and on a target with asymmetric access one watcher
/// per path, with the controller in `held` for it if there is one. On such a
/// target it waits for a connection on a serving path: for the timeout when a
/// path serves already, for the transition time when none does yet.
pub(crate) fn start(
    shared: &Arc<Shared>,
    controllers: Vec<Result<(Controller, Reader), Fault>>,
    held: Vec<Option<Held>>,
) -> Result<(), PoolError> {
    let now = Instant::now();
    let mut threads = Vec::with_capacity(controllers.len() + held.len() + 1);
    let mut last = None;
    let mut states = Vec::with_capacity(controllers.len());
    for (index, controller) in controllers.into_iter().enumerate() {
        states.push(match controller {
            Ok((controller, reader)) => {
                let at = reader.path;
                let (up, fault) = shared.adopt(index, at, controller, reader);
                if let Some(fault) = fault {
                    last = Some((up.session.path, fault));
                }
                State::Up(up)
            }
            Err(fault) => {
                let path = index % shared.paths.len();
                if shared.paths.ana && !matches!(fault, Fault::NotServed(_)) {
                    last = Some((shared.target.paths[path], fault));
                }
                State::Down {
                    attempt: 0,
                    at: now + BACKOFF_FIRST,
                    path: path + 1,
                }
            }
        });
    }
    if !shared.paths.ana && shared.lanes_up() == 0 {
        shared.close();
        let (path, fault) = last.unwrap_or((shared.target.paths[0], Fault::NoQueues));
        return Err(PoolError::Unreachable { path, fault });
    }
    for (index, state) in states.into_iter().enumerate() {
        let shared = shared.clone();
        threads.push(
            thread::Builder::new()
                .name(format!("virtax-pool-c{index}"))
                .spawn(move || shared.supervise(index, state)),
        );
    }
    if shared.paths.ana {
        for (path, held) in held.into_iter().enumerate() {
            let shared = shared.clone();
            threads.push(
                thread::Builder::new()
                    .name(format!("virtax-pool-p{path}"))
                    .spawn(move || shared.keep_path(path, held)),
            );
        }
    }
    let watcher = shared.clone();
    threads.push(
        thread::Builder::new()
            .name("virtax-pool-watch".to_owned())
            .spawn(move || watcher.watch()),
    );
    let drainer = shared.clone();
    threads.push(
        thread::Builder::new()
            .name("virtax-pool-drain".to_owned())
            .spawn(move || drainer.drainer()),
    );
    for t in threads {
        if let Err(e) = t {
            shared.close();
            return Err(PoolError::Unreachable {
                path: shared.target.paths[0],
                fault: Fault::from(e),
            });
        }
    }
    if shared.paths.ana {
        let wait = match shared.paths.any_serves() {
            true => shared.timeout,
            false => shared.paths.transition,
        };
        let until = now + wait;
        while shared.lanes_serving() == 0 && Instant::now() < until {
            shared.paths.wait_serving(until, || false);
            thread::sleep(TICK.min(until.saturating_duration_since(Instant::now())));
        }
        if shared.lanes_serving() == 0 {
            shared.close();
            let states = shared.paths.states();
            let fault = match states
                .iter()
                .find(|a| !matches!(a, Access::Unread | Access::Unattached))
            {
                Some(&access) if !shared.paths.any_serves() => Fault::NotServed(access),
                _ => last.as_ref().map_or(Fault::NoQueues, |(_, f)| f.clone()),
            };
            let path = last.map_or(shared.target.paths[0], |(path, _)| path);
            return Err(PoolError::Unreachable { path, fault });
        }
    }
    Ok(())
}

/// A flush whose Flushes are out, and what waits for its answer.
#[derive(Default)]
pub(crate) struct Flight {
    state: Mutex<FlightState>,
}

enum FlightState {
    Out(Vec<Done>),
    Answered(Result<(), PoolError>),
}

impl Default for FlightState {
    fn default() -> Self {
        Self::Out(Vec::new())
    }
}

impl Flight {
    /// Runs `done` with the flight's answer, at once when it has one.
    pub fn then(&self, done: Done) {
        let mut state = lock(&self.state);
        match &mut *state {
            FlightState::Out(waiting) => waiting.push(done),
            FlightState::Answered(outcome) => {
                let outcome = outcome.clone();
                drop(state);
                done(outcome);
            }
        }
    }

    fn answer(&self, outcome: &Result<(), PoolError>) {
        let was = std::mem::replace(
            &mut *lock(&self.state),
            FlightState::Answered(outcome.clone()),
        );
        let waiting = match was {
            FlightState::Out(waiting) => waiting,
            FlightState::Answered(_) => Vec::new(),
        };
        for done in waiting {
            done(outcome.clone());
        }
    }
}

/// Answers once every part it waits for has, with the first failure.
pub(crate) struct Joined {
    state: Mutex<(usize, Option<PoolError>, Option<Done>)>,
}

impl Joined {
    pub fn new(parts: usize, done: Done) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((parts, None, Some(done))),
        })
    }

    pub fn part(&self, outcome: Result<(), PoolError>) {
        let answer = {
            let mut state = lock(&self.state);
            state.0 -= 1;
            if let Err(error) = outcome
                && state.1.is_none()
            {
                state.1 = Some(error);
            }
            match state.0 {
                0 => state.2.take().map(|done| (done, state.1.take())),
                _ => None,
            }
        };
        if let Some((done, failed)) = answer {
            done(failed.map_or(Ok(()), Err));
        }
    }
}
