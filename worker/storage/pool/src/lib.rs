mod class;
mod command;
mod controller;
mod error;
mod link;
mod path;
mod pdu;
mod volume;
mod wire;

#[cfg(test)]
mod fake;
#[cfg(test)]
mod on_pool;
#[cfg(test)]
mod tests;

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use bytes::{Bytes, BytesMut};

use crate::command::{Finish, Op, Work};
use crate::controller::Controller;
use crate::path::Paths;
use crate::volume::{Held, KATO, Limits, Namespace, QUEUES, Reader, Shared, Zeroes};

pub use crate::class::{BACKGROUND_EVERY, Class, Queues, class, in_background};
pub use crate::error::{ConfigError, Fault, PoolError, Step};
pub use crate::path::Access;
pub use crate::pdu::{AnaState, ControllerIdentity, NamespaceIdentity, PduKind, Protocol, Status};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub paths: Vec<SocketAddr>,
    pub subsystem: String,
    pub host_nqn: String,
    pub host_id: [u8; 16],
}

/// `connections` controllers are kept, the n-th on path n, each with two I/O queues of 32 commands.
/// `timeout` bounds every command; a command is tried five times before it fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub target: Target,
    pub nguid: [u8; 16],
    pub connections: usize,
    pub timeout: Duration,
}

/// One namespace of an NVMe over TCP target. Clones share the connections, which close with the last clone.
#[derive(Clone)]
pub struct PoolVolume {
    handle: Arc<Handle>,
}

struct Handle {
    shared: Arc<Shared>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.shared.close();
    }
}

impl fmt::Debug for PoolVolume {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shared = &self.handle.shared;
        f.debug_struct("PoolVolume")
            .field("nsid", &shared.namespace.nsid)
            .field("size", &shared.size())
            .field("block", &(1u32 << shared.namespace.shift))
            .finish_non_exhaustive()
    }
}

fn validate(config: &Config) -> Result<(), ConfigError> {
    let t = &config.target;
    if t.paths.is_empty() {
        return Err(ConfigError::NoPaths);
    }
    if config.connections == 0 {
        return Err(ConfigError::NoConnections);
    }
    if config.timeout.is_zero() {
        return Err(ConfigError::NoTimeout);
    }
    for nqn in [&t.subsystem, &t.host_nqn] {
        if nqn.len() > pdu::NQN_MAX {
            return Err(ConfigError::LongNqn(nqn.len()));
        }
    }
    Ok(())
}

fn wait<T: Send + 'static>(
    start: impl FnOnce(Box<dyn FnOnce(Result<T, PoolError>) + Send>),
) -> Result<T, PoolError> {
    let (tx, rx) = mpsc::sync_channel(1);
    start(Box::new(move |r| {
        let _ = tx.send(r);
    }));
    rx.recv().unwrap_or(Err(PoolError::Closed))
}

type Tried = Result<(Controller, Option<NamespaceIdentity>), Fault>;

/// Sets up a controller on each of `paths` at once, and looks in each for the
/// namespace with the volume's NGUID.
fn try_paths(config: &Config, paths: &[usize]) -> Vec<(usize, Tried)> {
    let target = &config.target;
    thread::scope(|s| {
        let running: Vec<_> = paths
            .iter()
            .map(|&at| {
                let path = target.paths[at];
                let handle = s.spawn(move || {
                    let mut c = Controller::connect(target, path, KATO, config.timeout, QUEUES)?;
                    let found = c.find(&config.nguid)?;
                    Ok((c, found))
                });
                (at, handle)
            })
            .collect();
        running
            .into_iter()
            .map(|(at, h)| {
                (
                    at,
                    h.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
                )
            })
            .collect()
    })
}

/// One controller set up at connect, with what its path is to the volume.
struct Found {
    path: usize,
    controller: Controller,
    identity: Option<NamespaceIdentity>,
    reader: Option<Reader>,
    access: Access,
}

struct Piece {
    lba: u64,
    blocks: u32,
    offset: usize,
    len: usize,
}

impl PoolVolume {
    /// # Errors
    /// `Config` for a config that cannot work, `NoNamespace` when no path of
    /// the subsystem shows the NGUID, `Unreachable` when no controller could be
    /// set up. Controllers that fail here are retried in the background.
    ///
    /// On a target with asymmetric access every path is read: the volume is
    /// connected once a connection is up on a path that serves it, waited for
    /// as long as the timeout when one serves already and as long as the
    /// target's transition time when the NGUID is known but no path serves it
    /// yet; past that it is `Unreachable` with [`Fault::NotServed`].
    pub fn connect(config: &Config) -> Result<Self, PoolError> {
        validate(config)?;
        let target = &config.target;
        let n = target.paths.len();
        let first: Vec<usize> = (0..config.connections).map(|i| i % n).collect();
        let mut tries = try_paths(config, &first);
        let ana = tries
            .iter()
            .any(|(_, t)| matches!(t, Ok((c, _)) if c.identity.reports_ana));
        let watched: Vec<usize> = match ana {
            true => (0..n).filter(|p| !first.contains(p)).collect(),
            false => Vec::new(),
        };
        let io = tries.len();
        tries.extend(try_paths(config, &watched));
        let mut last: Option<(SocketAddr, Fault)> = None;
        let mut missing = false;
        let mut found: Vec<Option<Found>> = Vec::with_capacity(tries.len());
        let mut faults: Vec<Option<Fault>> = Vec::with_capacity(tries.len());
        for (path, tried) in tries {
            match tried {
                Ok((controller, identity)) => {
                    missing |= identity.is_none();
                    found.push(Some(Found {
                        path,
                        controller,
                        identity,
                        reader: None,
                        access: Access::Unread,
                    }));
                    faults.push(None);
                }
                Err(fault) => {
                    tracing::warn!(path = %target.paths[path], %fault, "pool controller did not come up");
                    last = Some((target.paths[path], fault.clone()));
                    found.push(None);
                    faults.push(Some(fault));
                }
            }
        }
        let Some(named) = found.iter().flatten().find_map(|f| f.identity.clone()) else {
            return Err(match (missing, last) {
                (true, _) => PoolError::NoNamespace(config.nguid),
                (false, Some((path, fault))) => PoolError::Unreachable { path, fault },
                (false, None) => PoolError::Unreachable {
                    path: target.paths[0],
                    fault: Fault::Closed,
                },
            });
        };
        let mut namespace = Namespace {
            nsid: named.nsid,
            nguid: named.nguid,
            shift: named.block_shift,
            size: named.bytes(),
        };
        let mut anatt = 0u8;
        if ana {
            for (i, slot) in found.iter_mut().enumerate() {
                let Some(f) = slot.as_mut() else { continue };
                anatt = anatt.max(f.controller.identity.anatt);
                let mut reader = Reader::new(f.path, &namespace, f.identity.as_ref());
                match reader.read(&mut f.controller, true, 0, false) {
                    Ok(access) => {
                        f.access = access.map_or(Access::Unattached, |read| read.access);
                        f.reader = Some(reader);
                    }
                    Err(fault) => {
                        tracing::warn!(path = %target.paths[f.path], %fault, "pool controller did not come up");
                        faults[i] = Some(fault);
                        *slot = None;
                    }
                }
            }
        }
        let mut states = vec![Access::Unread; n];
        for f in found.iter().flatten() {
            if states[f.path] == Access::Unread {
                states[f.path] = f.access;
            }
        }
        let transition = Duration::from_secs(u64::from(anatt)).max(config.timeout);
        let paths = Paths::new(ana, transition, states.clone());
        let serving = |f: &Found| paths.serves(f.path);
        if let Some(from) = found
            .iter()
            .flatten()
            .filter(|f| serving(f))
            .find_map(|f| f.identity.clone())
        {
            namespace.shift = from.block_shift;
            namespace.size = found
                .iter()
                .flatten()
                .filter(|f| serving(f))
                .filter_map(|f| f.identity.as_ref())
                .filter(|i| i.nguid == namespace.nguid && i.block_shift == namespace.shift)
                .map(NamespaceIdentity::bytes)
                .max()
                .unwrap_or(from.bytes());
        } else if ana {
            namespace.size = 0;
        }
        if ana {
            for f in found.iter_mut().flatten() {
                let disagrees = serving(f)
                    && f.identity
                        .as_ref()
                        .is_some_and(|i| volume::check_namespace(&namespace, i).is_err());
                if disagrees {
                    tracing::warn!(path = %target.paths[f.path], "a path of the pool volume tells it otherwise; it is not used");
                    f.access = Access::Disagrees;
                    paths.observe(f.path, Access::Disagrees, paths.ticket());
                }
            }
        }
        let usable: Vec<&Controller> = found
            .iter()
            .flatten()
            .filter(|f| {
                ana || f
                    .identity
                    .as_ref()
                    .is_some_and(|i| volume::check_namespace(&namespace, i).is_ok())
            })
            .map(|f| &f.controller)
            .collect();
        let limits = Limits::of(&usable, namespace.shift);
        if usable
            .iter()
            .any(|c| Limits::of(&[c], namespace.shift) != limits)
        {
            tracing::info!(
                largest = limits.transfer,
                "the paths of the pool volume take commands of different sizes; it works by the smallest"
            );
        }
        if ana {
            for (path, access) in paths.states().iter().enumerate() {
                tracing::info!(nsid = namespace.nsid, path = %target.paths[path], state = %access, "a path of the pool volume");
            }
        }
        let mut held: Vec<Option<Held>> = (0..n).map(|_| None).collect();
        let mut controllers: Vec<Result<(Controller, Reader), Fault>> = Vec::with_capacity(io);
        for (i, (slot, fault)) in found.into_iter().zip(faults).enumerate() {
            let outcome = match slot {
                None => Err(fault.unwrap_or(Fault::Closed)),
                Some(f) if !ana => match &f.identity {
                    None => {
                        tracing::warn!(path = %target.paths[f.path], fault = %Fault::NoNamespace, "pool controller did not come up");
                        Err(Fault::NoNamespace)
                    }
                    Some(identity) => match volume::check_namespace(&namespace, identity) {
                        Ok(()) => Ok((
                            f.controller,
                            Reader::new(f.path, &namespace, Some(identity)),
                        )),
                        Err(fault) => {
                            tracing::warn!(path = %target.paths[f.path], %fault, "pool controller did not come up");
                            Err(fault)
                        }
                    },
                },
                Some(f) => {
                    let reader = f
                        .reader
                        .unwrap_or_else(|| Reader::new(f.path, &namespace, None));
                    match (i < io, paths.serves(f.path)) {
                        (true, true) => Ok((f.controller, reader)),
                        (_, serves) => {
                            if held[f.path].is_none() {
                                held[f.path] = Some(Held {
                                    controller: f.controller,
                                    reader,
                                });
                            }
                            match serves {
                                true => Err(Fault::Closed),
                                false => Err(Fault::NotServed(f.access)),
                            }
                        }
                    }
                }
            };
            if i < io {
                controllers.push(outcome);
            }
        }
        let shared = Shared::new(
            target.clone(),
            config.timeout,
            namespace,
            limits,
            config.connections,
            paths,
        )
        .map_err(|e| PoolError::Unreachable {
            path: target.paths[0],
            fault: Fault::from(e),
        })?;
        volume::start(&shared, controllers, held)?;
        tracing::info!(
            nsid = namespace.nsid,
            size = shared.size(),
            block = 1u32 << namespace.shift,
            connections = shared.lanes_up(),
            largest = limits.transfer,
            "pool volume connected"
        );
        Ok(Self {
            handle: Arc::new(Handle { shared }),
        })
    }

    #[cfg(test)]
    fn kill_connection(&self, lane: usize) -> bool {
        self.shared().kill_lane(lane)
    }

    /// Holds, for a test, the placing of what waits in the backlog on the
    /// threads that do it at each tick, as a send the target does not take
    /// holds it.
    #[cfg(test)]
    fn hold_drains(&self, held: bool) {
        self.shared()
            .drain_held
            .store(held, std::sync::atomic::Ordering::SeqCst);
    }

    /// Runs `pause` once, for a test, in a drain that passed a Flush over,
    /// before it is put back.
    #[cfg(test)]
    fn before_put_back(&self, pause: Box<dyn FnOnce() + Send>) {
        *crate::command::lock(&self.shared().before_put_back) = Some(pause);
    }

    /// Closes the volume, for a test, as its last handle going does.
    #[cfg(test)]
    fn close_for_a_test(&self) {
        self.shared().close();
    }

    /// Holds, for a test, the watch's dropping of connections with an
    /// overdue command.
    #[cfg(test)]
    fn hold_overdue(&self, held: bool) {
        self.shared()
            .overdue_held
            .store(held, std::sync::atomic::Ordering::SeqCst);
    }

    /// Runs `pause` once, for a test, between a send of this volume's that
    /// failed and the shutting of its socket; none for none.
    #[cfg(test)]
    fn after_a_failed_send(&self, pause: Option<Box<dyn FnOnce() + Send>>) {
        *crate::command::lock(&self.shared().after_a_failed_send) = pause;
    }

    #[cfg(test)]
    fn connections_up(&self) -> usize {
        self.shared().lanes_up()
    }

    #[cfg(test)]
    fn largest_command(&self) -> u64 {
        self.shared().limits.transfer
    }

    fn shared(&self) -> &Arc<Shared> {
        &self.handle.shared
    }

    pub fn size(&self) -> u64 {
        self.shared().size()
    }

    /// Asks the target for the volume's size again, as when it was made larger
    /// while in use: the size only grows; a smaller answer is logged, never
    /// taken.
    ///
    /// # Errors
    /// `Unavailable` when no controller answers within the timeout, `Lost` when
    /// the one asked could not tell.
    pub fn refresh(&self) -> Result<u64, PoolError> {
        self.shared().refresh()
    }

    pub fn block(&self) -> u32 {
        1 << self.shared().namespace.shift
    }

    fn check(&self, at: u64, len: u64) -> Result<(), PoolError> {
        let block = u64::from(self.block());
        if !at.is_multiple_of(block) || !len.is_multiple_of(block) {
            return Err(PoolError::Unaligned {
                at,
                len,
                block: self.block(),
            });
        }
        match at.checked_add(len) {
            Some(end) if end <= self.size() => Ok(()),
            _ => Err(PoolError::OutOfRange {
                at,
                len,
                size: self.size(),
            }),
        }
    }

    fn pieces(&self, at: u64, len: u64, step: u64) -> impl Iterator<Item = Piece> {
        let shift = self.shared().namespace.shift;
        (0..len).step_by(step as usize).map(move |offset| {
            let n = (len - offset).min(step);
            Piece {
                lba: (at + offset) >> shift,
                blocks: (n >> shift) as u32,
                offset: offset as usize,
                len: n as usize,
            }
        })
    }

    fn run(&self, works: Vec<Work>, finish: Finish) {
        let op = Op::new(works.len(), finish);
        self.shared().submit(&op, works);
    }

    fn later<T: Send + 'static>(
        &self,
        done: impl FnOnce(T) + Send + 'static,
    ) -> impl FnOnce(T) + Send + 'static {
        let jobs = self.shared().completions.clone();
        move |outcome| {
            let _ = jobs.send(Box::new(move || done(outcome)));
        }
    }

    /// `done` runs once, on one of the volume's few completion threads, never on the caller's.
    pub fn read_then(
        &self,
        at: u64,
        len: usize,
        done: impl FnOnce(Result<Vec<u8>, PoolError>) + Send + 'static,
    ) {
        self.read_into(at, len, self.later(done));
    }

    /// Reads `into.len()` bytes at `at` into `into`, and hands the same buffer
    /// back filled: no buffer is allocated for the read. A failed read drops it.
    /// `done` runs once, on one of the volume's few completion threads, never on the caller's.
    pub fn read_into_then(
        &self,
        at: u64,
        into: Vec<u8>,
        done: impl FnOnce(Result<Vec<u8>, PoolError>) + Send + 'static,
    ) {
        self.read_into_buffer(at, BytesMut::from(Bytes::from(into)), self.later(done));
    }

    /// `done` runs once, on one of the volume's few completion threads, never on the caller's.
    pub fn write_then(
        &self,
        at: u64,
        data: Arc<[u8]>,
        done: impl FnOnce(Result<(), PoolError>) + Send + 'static,
    ) {
        self.write_from(at, Bytes::from_owner(data), self.later(done));
    }

    /// Writes `data` at `at` without copying it: the volume holds a share of
    /// it until the write is done, and lets go of it before `done` is told.
    /// `done` runs once, on one of the volume's few completion threads, never on the caller's.
    pub fn write_bytes_then(
        &self,
        at: u64,
        data: Bytes,
        done: impl FnOnce(Result<(), PoolError>) + Send + 'static,
    ) {
        self.write_from(at, data, self.later(done));
    }

    fn read_into(
        &self,
        at: u64,
        len: usize,
        done: impl FnOnce(Result<Vec<u8>, PoolError>) + Send + 'static,
    ) {
        self.read_into_buffer(at, BytesMut::zeroed(len), done);
    }

    fn read_into_buffer(
        &self,
        at: u64,
        mut whole: BytesMut,
        done: impl FnOnce(Result<Vec<u8>, PoolError>) + Send + 'static,
    ) {
        let len = whole.len();
        if let Err(e) = self.check(at, len as u64) {
            return done(Err(e));
        }
        if len == 0 {
            return done(Ok(Vec::from(whole)));
        }
        let works = self
            .pieces(at, len as u64, self.shared().limits.transfer)
            .map(|p| Work::Read {
                lba: p.lba,
                blocks: p.blocks,
                into: whole.split_to(p.len),
            })
            .collect();
        drop(whole);
        self.run(works, Finish::Read(Box::new(done)));
    }

    fn write_from(
        &self,
        at: u64,
        data: Bytes,
        done: impl FnOnce(Result<(), PoolError>) + Send + 'static,
    ) {
        if let Err(e) = self.check(at, data.len() as u64) {
            return done(Err(e));
        }
        if data.is_empty() {
            return done(Ok(()));
        }
        let works = self
            .pieces(at, data.len() as u64, self.shared().limits.transfer)
            .map(|p| Work::Write {
                lba: p.lba,
                blocks: p.blocks,
                data: data.clone(),
                start: p.offset,
                len: p.len,
            })
            .collect();
        self.run(works, Finish::Done(Box::new(done)));
    }

    fn write_zeroes_then(
        &self,
        at: u64,
        len: u64,
        done: impl FnOnce(Result<(), PoolError>) + Send + 'static,
    ) {
        if let Err(e) = self.check(at, len) {
            return done(Err(e));
        }
        if len == 0 {
            return done(Ok(()));
        }
        let shared = self.shared();
        let works = match shared.limits.zeroes {
            Zeroes::Command { largest } => self
                .pieces(at, len, largest)
                .map(|p| Work::Zeroes {
                    lba: p.lba,
                    blocks: p.blocks,
                })
                .collect(),
            Zeroes::Written => self
                .pieces(at, len, shared.limits.transfer)
                .map(|p| Work::Write {
                    lba: p.lba,
                    blocks: p.blocks,
                    data: shared.zeroes.clone(),
                    start: 0,
                    len: p.len,
                })
                .collect(),
        };
        self.run(works, Finish::Done(Box::new(done)));
    }

    fn flush_then(&self, done: impl FnOnce(Result<(), PoolError>) + Send + 'static) {
        let shared = self.shared();
        let (works, own, before) = shared.begin_flush();
        let parts = before.len() + usize::from(own.is_some());
        if parts == 0 {
            return done(Ok(()));
        }
        let joined = volume::Joined::new(parts, Box::new(done));
        for flight in before {
            let joined = Arc::clone(&joined);
            flight.then(Box::new(move |outcome| joined.part(outcome)));
        }
        if let Some(own) = own {
            let shared = Arc::clone(shared);
            self.run(
                works,
                Finish::Done(Box::new(move |outcome| {
                    shared.end_flight(&own, &outcome);
                    joined.part(outcome);
                })),
            );
        }
    }

    /// # Errors
    /// `Unaligned` or `OutOfRange` for a range that is not whole blocks inside the volume; otherwise
    /// `Refused`, `TimedOut`, `Lost` or `Unavailable` for the first command that failed for good.
    pub fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolError> {
        let data = wait(|done| self.read_into(at, into.len(), done))?;
        into.copy_from_slice(&data);
        Ok(())
    }

    /// # Errors
    /// As [`PoolVolume::read`]. A write is safe only once a later [`PoolVolume::flush`] has succeeded.
    pub fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolError> {
        let data = Bytes::copy_from_slice(data);
        wait(|done| self.write_from(at, data, done))
    }

    /// # Errors
    /// As [`PoolVolume::write`].
    pub fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolError> {
        wait(|done| self.write_zeroes_then(at, len, done))
    }

    /// Flushes every controller that completed a write since its last flush.
    ///
    /// # Errors
    /// `Unflushed` when such a controller was lost first: what was written through it may not be safe.
    pub fn flush(&self) -> Result<(), PoolError> {
        wait(|done| self.flush_then(done))
    }
}

#[derive(Clone, Debug)]
pub struct Identified {
    pub path: SocketAddr,
    pub cntlid: u16,
    pub cap: u64,
    pub cpda: u8,
    pub max_h2c_data: u32,
    pub queues: u16,
    pub largest_transfer: Option<u64>,
    pub largest_zeroes: Option<u64>,
    pub controller: ControllerIdentity,
    pub namespaces: Vec<NamespaceIdentity>,
}

/// What one controller at `path` says about itself and every namespace it shows, without touching their blocks.
///
/// # Errors
/// `Unreachable` when the controller cannot be set up or does not answer.
pub fn identify(
    target: &Target,
    path: SocketAddr,
    timeout: Duration,
) -> Result<Identified, PoolError> {
    let unreachable = |fault| PoolError::Unreachable { path, fault };
    let mut c = Controller::connect(target, path, KATO, timeout, QUEUES).map_err(unreachable)?;
    let namespaces = c.namespaces().map_err(unreachable)?;
    let ic = c.ic();
    Ok(Identified {
        path,
        cntlid: c.cntlid,
        cap: c.cap,
        cpda: ic.cpda,
        max_h2c_data: ic.max_h2c_data,
        queues: c.queues,
        largest_transfer: c.largest_transfer(),
        largest_zeroes: c.largest_zeroes(),
        controller: c.identity.clone(),
        namespaces,
    })
}
