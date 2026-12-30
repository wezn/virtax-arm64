use std::collections::BTreeMap;
use std::ffi::CString;
use std::io;
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming};
use virtax_init_proto::init::init_server::{Init, InitServer};
use virtax_init_proto::init::{
    AcceptRequest, BeginAnswer, BeginRequest, Chunk, ExecRequest, JoinRequest, Line, ListenAnswer,
    ListenRequest, LogsRequest, Mount, StopAnswer, StopRequest, Stream, TunnelRequest, WhenItEnds,
    Written,
};
use virtax_init_proto::init::{CallRequest, Hook, ToldAnswer, ToldRequest};

use crate::children::{Children, KILLED};
use crate::disks::{self, Devices};
use crate::environment;
use crate::files;
use crate::handoff::{self, Handoff};
use crate::log::{self, Log};
use crate::services::{self, Services};
use crate::signals::StopSignal;
use crate::spawn::{self, Ending, Plan, Stdio};
use crate::tunnel::Waiting;
use crate::users::{self, User};

const AGAIN: Duration = Duration::from_secs(1);
const FIT: Duration = Duration::from_secs(2);
const HANDING: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    Now,
    Before,
}

struct Running {
    pid: i32,
    pidfd: OwnedFd,
    output: OwnedFd,
    errors: OwnedFd,
}

#[derive(Default)]
struct State {
    begun: Option<BeginRequest>,
    known: crate::nets::Known,
    dropped: bool,
    mounted: Vec<Mount>,
    /// What init knows of each disk it mounted, by the path it is at.
    marks: BTreeMap<String, disks::Mark>,
    stopping: bool,
    runs: u32,
    command: Option<Running>,
    unanswered: Option<Ending>,
}

/// The files a begin is told, and those the begin before it was told.
struct Telling<'a> {
    files: &'a [virtax_init_proto::init::File],
    earlier: &'a [virtax_init_proto::init::File],
}

struct Changed {
    known: crate::nets::Known,
    dropped: bool,
    mounted: Vec<Mount>,
    marked: Vec<(String, disks::Mark)>,
    unmounted: Vec<Mount>,
}

#[derive(Debug, thiserror::Error)]
enum Unmade {
    #[error("the disk {block} at {at} is in use inside the machine")]
    Busy { block: String, at: String },
    #[error("the machine has no interface for the net {0} yet")]
    NoInterface(String),
    #[error("a newer telling came")]
    Superseded,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// The disks a begin keeps mounted, mounts and lets go, and what init knows
/// of those it mounted.
struct Mounts {
    kept: Vec<Mount>,
    wanted: Vec<Mount>,
    gone: Vec<Mount>,
    marks: BTreeMap<String, disks::Mark>,
}

/// How deep a path is: a disk mounted under another is let go before it and
/// mounted after it.
fn depth(mount: &Mount) -> usize {
    Path::new(&mount.at).components().count()
}

/// What became of a disk init mounted, by its mark: decided by the mount's id
/// and the disk's device number, never by what else is mounted at its path.
enum Now {
    /// Its mount is no longer there (unmounted inside the machine, or taken
    /// with a mount it was under): it is let go already.
    Gone,
    /// Its disk left the machine (none named so now, or another device), and
    /// its mount is the one its path reaches: detached.
    Left,
    /// Its disk left, and another mount is over it: it goes with that mount.
    LeftUnder,
    /// Its disk is there, and another mount is over it.
    Under,
    /// Its disk is there and its mount is the one its path reaches.
    There,
}

fn now(devices: &Devices, mount: &Mount, mark: &disks::Mark) -> io::Result<Now> {
    if !disks::there(mark.id)? {
        return Ok(Now::Gone);
    }
    let reached = disks::top(Path::new(&mount.at))? == Some(mark.id);
    let left = devices.number(&mount.block) != Some(mark.disk);
    Ok(match (left, reached) {
        (true, true) => Now::Left,
        (true, false) => Now::LeftUnder,
        (false, false) => Now::Under,
        (false, true) => Now::There,
    })
}

impl Changed {
    /// Lets go of a disk whose mount is the one its path reaches: with its
    /// mark, only that mount.
    fn unmount(&mut self, mount: Mount, mark: Option<&disks::Mark>) -> Result<(), Unmade> {
        match disks::unmount(Path::new(&mount.at), mark.map(|mark| mark.id)) {
            Ok(how) => {
                tracing::info!(block = %mount.block, at = %mount.at, ?how, "a disk is let go");
                self.unmounted.push(mount);
                Ok(())
            }
            Err(disks::Unmounting::Busy(_)) => Err(Unmade::Busy {
                block: mount.block,
                at: mount.at,
            }),
            Err(disks::Unmounting::Io(error)) => Err(Unmade::Io(error)),
        }
    }

    fn make(
        &mut self,
        mounts: Mounts,
        told: Telling<'_>,
        nets: &[virtax_init_proto::init::NetSettings],
        host: &str,
        before: Option<&str>,
        newer: &dyn Fn() -> bool,
    ) -> Result<(), Unmade> {
        if newer() {
            return Err(Unmade::Superseded);
        }
        crate::hostname::set(host)?;
        self.known.set_unless(nets, newer).map_err(|unset| {
            if crate::nets::Known::superseded(&unset) {
                return Unmade::Superseded;
            }
            match crate::nets::Known::no_interface(&unset) {
                Some(net) => Unmade::NoInterface(net.to_owned()),
                None => Unmade::Io(io::Error::other(unset)),
            }
        })?;
        // A newer telling came while the nets were set: nothing more of this
        // one is applied, neither disks nor files nor the hostname's file.
        if newer() {
            return Err(Unmade::Superseded);
        }
        let devices = Devices::open()?;
        if !self.dropped {
            disks::drop_into_image(&devices)?;
            self.dropped = true;
        }
        crate::hostname::write(Path::new("/"), host, before)?;
        let Mounts {
            kept,
            mut wanted,
            gone,
            marks,
        } = mounts;
        // Deepest first, so that a disk under another is seen before the
        // one over it is detached.
        let staying = kept.clone();
        let mut known: Vec<(Mount, bool)> = gone
            .into_iter()
            .map(|mount| (mount, false))
            .chain(kept.into_iter().map(|mount| (mount, true)))
            .collect();
        known.sort_by_key(|(mount, _)| std::cmp::Reverse(depth(mount)));
        for (mount, keep) in known {
            let at = Path::new(&mount.at);
            // A disk mounted by an init before marks were kept (handed over
            // from an older library) is let go by its path, as it was.
            let Some(mark) = marks.get(&mount.at) else {
                if !keep {
                    self.unmount(mount, None)?;
                }
                continue;
            };
            match now(&devices, &mount, mark)? {
                Now::There if keep => {}
                Now::There => self.unmount(mount, Some(mark))?,
                Now::Under if keep => {}
                Now::Under => {
                    return Err(Unmade::Busy {
                        block: mount.block,
                        at: mount.at,
                    });
                }
                Now::Gone => {
                    tracing::info!(block = %mount.block, at = %mount.at, "a disk's mount is no longer there: it is let go");
                    self.unmounted.push(mount.clone());
                    if keep && devices.number(&mount.block).is_some() {
                        wanted.push(mount);
                    }
                }
                Now::Left => {
                    // A disk that left while mounted (taken away before or
                    // as init mounted it) leaves its file system shut down
                    // at its path: it is detached, with nothing synced, and
                    // mounted again when the disk is back.
                    disks::detach(at, Some(mark.id))?;
                    let back = devices.number(&mount.block).is_some();
                    tracing::warn!(block = %mount.block, at = %mount.at, back, "a disk left the machine while mounted: it is let go");
                    self.unmounted.push(mount.clone());
                    if keep && back {
                        wanted.push(mount);
                    }
                }
                Now::LeftUnder => {
                    tracing::warn!(block = %mount.block, at = %mount.at, "a disk left the machine while mounted, under another mount at its path: it goes with that mount");
                    if !keep {
                        self.unmounted.push(mount);
                    }
                }
            }
        }
        // A disk kept under one that was detached went with it: mounted
        // again, after the one it was under.
        for mount in staying {
            let gone_with = match marks.get(&mount.at) {
                Some(mark) => !disks::there(mark.id)?,
                None => false,
            };
            if gone_with && !self.unmounted.contains(&mount) {
                tracing::info!(block = %mount.block, at = %mount.at, "a disk went with the one it was under: it is mounted again");
                self.unmounted.push(mount.clone());
                if devices.number(&mount.block).is_some() {
                    wanted.push(mount);
                }
            }
        }
        // Parents first.
        wanted.sort_by_key(depth);
        for mount in wanted {
            let mark = disks::mount_at(&devices, &mount.block, Path::new(&mount.at))?;
            self.marked.push((mount.at.clone(), mark));
            self.mounted.push(mount);
        }
        self.known.name_servers(Path::new("/"))?;
        Ok(crate::told::tell(Path::new("/"), told.files, told.earlier)?)
    }
}

/// How long an ask of how the command ended waits for an end to come.
const ENDED_WAIT: Duration = Duration::from_secs(30);

/// How long an ask of how the command ended waits: [`ENDED_WAIT`]; a debug
/// build (init's own benches) may be given a shorter one by
/// `VIRTAX_INIT_ENDED_WAIT_MS`, so that a test of what its answer does
/// takes no half minute. A release build reads nothing of it.
fn ended_wait() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(wait) = std::env::var("VIRTAX_INIT_ENDED_WAIT_MS")
        .ok()
        .and_then(|wait| wait.parse().ok())
    {
        return Duration::from_millis(wait);
    }
    ENDED_WAIT
}
/// How long a machine going off because its command ended waits for its
/// worker to have heard how the command ended.
const HOLD: Duration = Duration::from_secs(5);
/// How long after its last ask a worker counts as asking.
const ASKING: Duration = Duration::from_secs(60);

/// What a worker hears of the command's ends (initService.ended).
struct Told {
    /// The last end, by its number since the machine was started, and
    /// whether the machine goes off after it.
    last: watch::Sender<Option<(u64, Ending, bool)>>,
    /// The highest end a worker has asked past, so heard.
    heard: watch::Sender<u64>,
    /// How many asks wait now, and when one was last made or answered.
    asking: std::sync::atomic::AtomicUsize,
    lately: Mutex<Option<tokio::time::Instant>>,
}

impl Told {
    fn new(last: Option<(u64, Ending, bool)>, heard: u64, asked: bool) -> Self {
        Self {
            heard: watch::channel(heard).0,
            last: watch::channel(last).0,
            asking: std::sync::atomic::AtomicUsize::new(0),
            lately: Mutex::new(asked.then(tokio::time::Instant::now)),
        }
    }

    /// Counts an end of the command, after which the machine goes off or
    /// not: its number.
    fn record(&self, ending: Ending, goes_off: bool) -> u64 {
        let mut number = 0;
        self.last.send_modify(|last| {
            number = last.map_or(0, |(number, _, _)| number) + 1;
            *last = Some((number, ending, goes_off));
        });
        number
    }

    fn number(&self) -> u64 {
        self.last.borrow().map_or(0, |(number, _, _)| number)
    }

    /// Whether a worker asks: an ask waits now, or one was made or answered
    /// lately. A worker that never asks (a build before the question) is not
    /// waited for.
    fn asked(&self) -> bool {
        self.asking.load(std::sync::atomic::Ordering::Acquire) > 0
            || self
                .lately
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some_and(|at| at.elapsed() < ASKING)
    }

    fn touched(&self) {
        *self.lately.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(tokio::time::Instant::now());
    }

    /// Waits, at most HOLD, until a worker that asks has asked past end
    /// `number`: what came of it.
    async fn held(&self, number: u64) -> Held {
        if !self.asked() {
            return Held::NotAsked;
        }
        let mut heard = self.heard.subscribe();
        match tokio::time::timeout(HOLD, heard.wait_for(|heard| *heard >= number)).await {
            Ok(_) => Held::Heard,
            Err(_) => Held::NotTaken,
        }
    }

    /// A machine made from another machine's point: the command's ends are
    /// that machine's, not this one's.
    fn forget(&self) {
        self.last.send_replace(None);
        self.heard.send_replace(0);
    }

    async fn answer(&self, after: u64) -> virtax_init_proto::init::EndedAnswer {
        use std::sync::atomic::Ordering;
        self.asking.fetch_add(1, Ordering::AcqRel);
        self.touched();
        self.heard.send_if_modified(|heard| {
            let past = after > *heard && after <= self.number();
            if past {
                *heard = after;
            }
            past
        });
        let mut last = self.last.subscribe();
        // An end past `after`, or one before it: a caller whose number is
        // not this machine's (it asked another machine, or before a boot)
        // is told the last end at once.
        let waited = tokio::time::timeout(
            ended_wait(),
            last.wait_for(|last| last.is_some_and(|(number, _, _)| number != after)),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .and_then(|last| *last);
        self.asking.fetch_sub(1, Ordering::AcqRel);
        self.touched();
        virtax_init_proto::init::EndedAnswer {
            end: waited.map(|(number, ending, goes_off)| end(number, ending, goes_off)),
        }
    }
}

/// Whether `request` begins another machine than the one init ran for: one
/// made from that machine's point, whose command's ends are not its own.
fn made_from_another(begun: Option<&BeginRequest>, request: &BeginRequest) -> bool {
    begun.is_some_and(|begun| begun.machine != request.machine)
}

fn end(number: u64, ending: Ending, goes_off: bool) -> virtax_init_proto::init::End {
    use virtax_init_proto::init::end::How;
    virtax_init_proto::init::End {
        number,
        goes_off,
        how: Some(match ending {
            Ending::Code(code) => How::Code(code),
            Ending::Signal(signal) => {
                How::Signal(nix::sys::signal::Signal::try_from(signal).map_or_else(
                    |_| signal.to_string(),
                    |known| known.as_str().trim_start_matches("SIG").to_owned(),
                ))
            }
        }),
    }
}

/// What came of holding a machine going off for its worker to hear how the
/// command ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Held {
    /// No worker asks: the machine is not held.
    NotAsked,
    Heard,
    /// The worker did not ask past the end in time.
    NotTaken,
}

/// How an end of the command is counted: as a new one; as one counted
/// already, which a library hands over unanswered; or not at all, one whose
/// way is not known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Counting {
    New,
    Counted,
    Unknown,
}

pub struct Machine {
    told: Told,
    state: Mutex<State>,
    services: Services,
    serial: tokio::sync::Mutex<()>,
    /// How many tellings (begins), stops and hand-offs have come: a begin
    /// whose number is below it is no longer the newest word, and its wait
    /// for a net's device gives up.
    tellings: Arc<std::sync::atomic::AtomicU64>,
    log: Arc<Log>,
    children: Arc<Children>,
    ends: watch::Sender<u32>,
    waiting: Arc<Waiting>,
    /// Said once a stop is asked: a machine held for its worker to hear how
    /// its command ended is held no longer, for a person's stop is never
    /// kept waiting by it.
    stop_asked: watch::Sender<bool>,
}

/// Whether the machine goes off after `ending` by itself: unless init starts
/// the command again (whenItEnds restart, or restart on failure after one
/// that failed) or the command asked the machine to restart. An end init's
/// own stop brought about is not one: the machine stops because it was
/// asked to, and shows no end it did not have.
fn goes_off(state: &State, ending: Ending) -> bool {
    if state.stopping {
        return false;
    }
    match (ending.asked(), policy(state)) {
        (Some(off), _) => off == disks::Off::PowerOff,
        (None, WhenItEnds::Restart) => false,
        (None, WhenItEnds::RestartOnFailure) => !ending.failed(),
        (None, WhenItEnds::Stop) => true,
    }
}

/// Whether a newer word (a begin, a stop, a hand-off) has come since the one
/// that holds it.
#[derive(Debug, Clone)]
struct Newer {
    mine: u64,
    tellings: Arc<std::sync::atomic::AtomicU64>,
}

impl Newer {
    fn came(&self) -> bool {
        self.tellings.load(std::sync::atomic::Ordering::SeqCst) > self.mine
    }
}

/// What a begin a newer word overtook answers: its caller, when it still
/// asks, tells init again.
fn superseded() -> Status {
    Status::aborted("a newer telling came")
}

fn policy(state: &State) -> WhenItEnds {
    state
        .begun
        .as_ref()
        .and_then(|begun| begun.run.as_ref())
        .and_then(|run| WhenItEnds::try_from(run.when_it_ends).ok())
        .unwrap_or(WhenItEnds::Stop)
}

fn strangers(known: &[i32]) -> Vec<i32> {
    let parent = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_str()?.parse::<i32>().ok())
        .filter(|pid| !known.contains(pid))
        .filter(|pid| {
            std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .ok()
                .and_then(|stat| {
                    let (_, after) = stat.rsplit_once(')')?;
                    let mut fields = after.split_whitespace();
                    let living = fields.next()? != "Z";
                    let child = fields.next()?.parse::<i32>().ok()? == parent;
                    Some(living && child)
                })
                .unwrap_or(false)
        })
        .collect()
}

fn internal(why: impl std::fmt::Display) -> Status {
    Status::internal(why.to_string())
}

pub type Variables = BTreeMap<String, Vec<u8>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unset {
    pub name: String,
    pub why: &'static str,
}

impl std::fmt::Display for Unset {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.name, self.why)
    }
}

pub fn settable(given: impl IntoIterator<Item = (String, Vec<u8>)>) -> (Variables, Vec<Unset>) {
    let mut set = Variables::new();
    let mut unset = Vec::new();
    for (name, value) in given {
        let why = if name.is_empty() {
            Some("the name is empty")
        } else if name.contains(['=', '\0']) {
            Some("the name has an equals sign or a zero byte")
        } else if value.contains(&0) {
            Some("the value has a zero byte")
        } else {
            None
        };
        match why {
            Some(why) => unset.push(Unset { name, why }),
            None => {
                set.insert(name, value);
            }
        }
    }
    (set, unset)
}

pub fn program(name: &str, variables: &Variables) -> PathBuf {
    if name.contains('/') {
        return PathBuf::from(name);
    }
    let path = variables
        .get("PATH")
        .map(|path| String::from_utf8_lossy(path).into_owned());
    path.as_deref()
        .unwrap_or(environment::STANDARD_PATH)
        .split(':')
        .map(|directory| Path::new(directory).join(name))
        .find(|candidate| {
            candidate
                .metadata()
                .is_ok_and(|found| found.is_file() && found.permissions().mode() & 0o111 != 0)
        })
        .unwrap_or_else(|| PathBuf::from(name))
}

pub fn text(value: impl AsRef<[u8]>) -> io::Result<CString> {
    CString::new(value.as_ref()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

pub fn plan(
    command: &[String],
    variables: &Variables,
    cwd: &Path,
    user: User,
    stdio: Stdio,
) -> io::Result<Plan> {
    let first = command
        .first()
        .ok_or_else(|| io::Error::other("there is no command to run"))?;
    Ok(Plan {
        program: text(program(first, variables).as_os_str().as_bytes())?,
        argv: command.iter().map(text).collect::<io::Result<_>>()?,
        envp: variables
            .iter()
            .map(|(name, value)| {
                let mut pair = name.as_bytes().to_vec();
                pair.push(b'=');
                pair.extend_from_slice(value);
                text(&pair)
            })
            .collect::<io::Result<_>>()?,
        cwd: text(cwd.as_os_str().as_bytes())?,
        identity: user.identity,
        stdio,
    })
}

fn runtime_directory(user: &User) -> io::Result<()> {
    runtime_directory_in(Path::new("/"), user)
}

/// Makes the command's working directory when the machine has none there,
/// as runc (which containerd and CRI-O run) and Docker make a container's:
/// with each directory missing on the way, root's and 0755, before the
/// command's user is taken. An image may name a working directory none of
/// its layers has. One that is there is left as it is.
fn working_directory_in(root: &Path, cwd: &Path) -> io::Result<()> {
    use nix::fcntl::OFlag;
    let inside = root.join(cwd.strip_prefix("/").unwrap_or(cwd));
    match std::fs::metadata(&inside) {
        Ok(seen) if seen.is_dir() => return Ok(()),
        Ok(_) => {
            return Err(io::Error::other(format!(
                "the working directory {} is not a directory",
                cwd.display()
            )));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(io::Error::other(format!(
                "cannot reach the working directory {}: {error}",
                cwd.display()
            )));
        }
    }
    let made = nix::fcntl::open(
        root,
        OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )
    .map_err(io::Error::from)
    .and_then(|top| crate::way::directory(&top, cwd.as_os_str().as_bytes()));
    match made {
        Ok(_) => {
            tracing::info!(cwd = %cwd.display(), "the working directory is made, the image having none");
            Ok(())
        }
        Err(error) => Err(io::Error::other(format!(
            "cannot make the working directory {}: {error}",
            cwd.display()
        ))),
    }
}

/// Makes `/run/user/UID` under `root` the user's alone (0700), reaching it by
/// descriptor: a link put at its place is refused, never followed.
fn runtime_directory_in(root: &Path, user: &User) -> io::Result<()> {
    use nix::fcntl::OFlag;
    let top = nix::fcntl::open(
        root,
        OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    let users = crate::way::directory(&top, b"run/user")?;
    let name = user.identity.uid.to_string();
    match nix::sys::stat::mkdirat(&users, name.as_str(), nix::sys::stat::Mode::S_IRWXU) {
        Ok(()) | Err(nix::errno::Errno::EEXIST) => {}
        Err(errno) => return Err(errno.into()),
    }
    let directory = nix::fcntl::openat(
        &users,
        name.as_str(),
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    nix::unistd::fchown(
        &directory,
        Some(nix::unistd::Uid::from_raw(user.identity.uid)),
        Some(nix::unistd::Gid::from_raw(user.identity.gid)),
    )?;
    nix::sys::stat::fchmod(&directory, nix::sys::stat::Mode::S_IRWXU)?;
    Ok(())
}

fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC).map_err(io::Error::from)
}

fn adopt(fd: i32) -> Option<OwnedFd> {
    // SAFETY: the previous library handed this descriptor over open, and nothing else owns it now.
    (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Writes `file` at its path under `root` and nowhere else: its directory is
/// reached by descriptor ([`crate::way::directory`]), and the file is made
/// there under a staged name, given its owner and mode, written whole and
/// only then renamed to its own name, all by that directory's descriptor,
/// and the rename made to last: what init wrote, as it left it.
#[cfg(test)]
pub(crate) fn write_file(
    root: &Path,
    file: &virtax_init_proto::init::File,
) -> io::Result<crate::told::Wrote> {
    let staged = stage_file(root, file, |_, _| Ok(()), Durable::Now)?;
    let wrote = staged.wrote.clone();
    let (directory, _) = staged.place().map_err(|error| not_written(file, &error))?;
    crate::told::synced(&directory).map_err(|error| not_written(file, &error))?;
    Ok(wrote)
}

/// How a staged file is made to last before it is renamed into place:
/// whole, as it is written; or later, by its caller, its own data with
/// [`Staged::sync_data_again`] and what describes it with its directory's sync
/// after the rename.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Durable {
    Now,
    Later,
}

/// A file init has written whole under its staged name, beside where it
/// goes: put in place by [`Staged::place`] or [`Staged::place_in`], or taken
/// away when dropped unplaced. It holds its file only until
/// [`Staged::let_go`], and its directory (by an `O_PATH` descriptor, which
/// the files of a telling in one directory share, see [`Staged::share`])
/// until it is placed or taken away, wherever that directory goes meanwhile;
/// a directory past the most a telling holds is taken again by its way each
/// time, and only while it is the same.
pub(crate) struct Staged {
    pub wrote: crate::told::Wrote,
    pub name: Vec<u8>,
    /// The way to its directory from the root, as told.
    pub parent: Vec<u8>,
    root: std::path::PathBuf,
    within: (u64, u64),
    directory: Option<std::sync::Arc<OwnedFd>>,
    staged: Vec<u8>,
    handle: Option<std::fs::File>,
    placed: bool,
}

impl Staged {
    /// Lets go of its file: its data is made to last later by
    /// [`Staged::sync_data_again`].
    pub fn let_go(&mut self) {
        self.handle = None;
    }

    /// Holds its directory by the one descriptor `directories` has of it,
    /// so that the files of a telling in one directory hold one between
    /// them; when `directories` holds `most` others already, it lets go of
    /// it, and takes it again by its way.
    pub fn share(
        &mut self,
        directories: &mut std::collections::BTreeMap<(u64, u64), std::sync::Arc<OwnedFd>>,
        most: usize,
    ) {
        let held = self.directory.take();
        self.directory = match (directories.get(&self.within), held) {
            (Some(shared), _) => Some(std::sync::Arc::clone(shared)),
            (None, Some(own)) if directories.len() < most => {
                directories.insert(self.within, std::sync::Arc::clone(&own));
                Some(own)
            }
            (None, _) => None,
        };
    }

    /// Runs `with` in its directory: the one it holds, or the one at its way
    /// while that is still the one it was written in.
    fn in_directory<T>(&self, with: impl FnOnce(&OwnedFd) -> io::Result<T>) -> io::Result<T> {
        if let Some(directory) = &self.directory {
            return with(directory);
        }
        let top = nix::fcntl::open(
            self.root.as_path(),
            nix::fcntl::OFlag::O_PATH
                | nix::fcntl::OFlag::O_DIRECTORY
                | nix::fcntl::OFlag::O_CLOEXEC,
            nix::sys::stat::Mode::empty(),
        )?;
        let directory = crate::way::existing(&top, &self.parent)?;
        self.check_within(&directory)?;
        with(&directory)
    }

    fn check_within(&self, directory: &OwnedFd) -> io::Result<()> {
        let at = nix::sys::stat::fstat(directory)?;
        match (at.st_dev, at.st_ino) == self.within {
            true => Ok(()),
            false => Err(io::Error::other(format!(
                "/{} is no longer the directory a file was written in",
                String::from_utf8_lossy(&self.parent)
            ))),
        }
    }

    /// Makes the file's own data last, never what other programs wrote on
    /// the same file system (which a sync of all of it would wait for), once
    /// let go: opened again under its staged name in its directory, only
    /// while it is the file written.
    pub fn sync_data_again(&self) -> io::Result<()> {
        self.in_directory(|directory| {
            let opened = std::fs::File::from(nix::fcntl::openat(
                directory,
                self.staged.as_slice(),
                nix::fcntl::OFlag::O_RDONLY
                    | nix::fcntl::OFlag::O_NOFOLLOW
                    | nix::fcntl::OFlag::O_NONBLOCK
                    | nix::fcntl::OFlag::O_CLOEXEC,
                nix::sys::stat::Mode::empty(),
            )?);
            if nix::sys::stat::fstat(&opened)?.st_ino != self.wrote.inode {
                return Err(io::Error::other(format!(
                    "the file staged for /{}/{} is no longer the one written",
                    String::from_utf8_lossy(&self.parent),
                    String::from_utf8_lossy(&self.name)
                )));
            }
            opened.sync_data()
        })
    }

    /// Renames the file into place in the directory it was written in: what
    /// is at its name from now on. The rename is made to last only once its
    /// directory is synced.
    #[cfg(test)]
    pub fn place(mut self) -> io::Result<(OwnedFd, Vec<u8>)> {
        let directory = self.in_directory(|directory| directory.try_clone())?;
        let name = self.name.clone();
        nix::fcntl::renameat(
            &directory,
            self.staged.as_slice(),
            &directory,
            name.as_slice(),
        )?;
        self.placed = true;
        Ok((directory, name))
    }

    /// As [`Staged::place`], only when `directory`, taken again by its way,
    /// is still the one the file was written in: never elsewhere, and never
    /// in that one gone elsewhere. Refused, the staged copy is taken away.
    pub fn place_in(mut self, directory: &OwnedFd) -> io::Result<()> {
        self.check_within(directory)?;
        let held = self.directory.as_deref().unwrap_or(directory);
        nix::fcntl::renameat(held, self.staged.as_slice(), held, self.name.as_slice())?;
        self.placed = true;
        Ok(())
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.placed {
            let _ = self.in_directory(|directory| {
                Ok(nix::unistd::unlinkat(
                    directory,
                    self.staged.as_slice(),
                    nix::unistd::UnlinkatFlags::NoRemoveDir,
                )?)
            });
        }
    }
}

/// The longest name a Linux file system takes, in bytes.
pub(crate) const NAME_MAX: usize = 255;

/// The name `name` is staged under by init of process `pid`, beside it:
/// `.<name>.virtax-<pid>`, or, where that is longer than a name may be,
/// `.<the SHA-256 of name, in hex>.virtax-<pid>`, found again from the name
/// alone ([`crate::told`]'s `staged_for`). Never longer than [`NAME_MAX`].
pub(crate) fn staged_name(name: &[u8], pid: u32) -> Vec<u8> {
    let suffix = format!(".virtax-{pid}");
    let mut staged = b".".to_vec();
    match 1 + name.len() + suffix.len() <= NAME_MAX {
        true => staged.extend_from_slice(name),
        false => staged.extend_from_slice(staged_digest(name).as_bytes()),
    }
    staged.extend_from_slice(suffix.as_bytes());
    staged
}

/// What a name too long to stage as it is is staged under: its SHA-256, in
/// hex.
pub(crate) fn staged_digest(name: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(name)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn not_written(file: &virtax_init_proto::init::File, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("the file {} is not written: {error}", file.path),
    )
}

/// Writes `file` whole under a staged name beside its path, its owner and
/// mode given, nothing at its own name yet. `refuse` sees the directory and
/// the name before anything is written there, and may refuse them.
pub(crate) fn stage_file(
    root: &Path,
    file: &virtax_init_proto::init::File,
    refuse: impl Fn(&OwnedFd, &[u8]) -> io::Result<()>,
    durable: Durable,
) -> io::Result<Staged> {
    stage_file_whole(root, file, refuse, durable).map_err(|error| not_written(file, &error))
}

fn stage_file_whole(
    root: &Path,
    file: &virtax_init_proto::init::File,
    refuse: impl Fn(&OwnedFd, &[u8]) -> io::Result<()>,
    durable: Durable,
) -> io::Result<Staged> {
    use std::io::Write;

    let path = file.path.trim_start_matches('/').as_bytes();
    let (parent, name) = match path.iter().rposition(|byte| *byte == b'/') {
        Some(at) => (&path[..at], &path[at + 1..]),
        None => (&path[..0], path),
    };
    if name.is_empty() || name == b"." || name == b".." {
        return Err(io::Error::other(format!(
            "{} is not a file's path",
            file.path
        )));
    }
    let owner = match &file.user {
        Some(user) => Some(
            users::find(root, Some(user)).map_err(|users::NoSuchUser(user)| {
                io::Error::other(format!("the machine has no user {user}"))
            })?,
        ),
        None => None,
    };
    let top = nix::fcntl::open(
        root,
        nix::fcntl::OFlag::O_PATH | nix::fcntl::OFlag::O_DIRECTORY | nix::fcntl::OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    let directory = crate::way::directory(&top, parent)?;
    refuse(&directory, name)?;
    let mode = file.mode.unwrap_or(0o644);
    let staged = staged_name(name, std::process::id());
    let _ = nix::unistd::unlinkat(
        &directory,
        staged.as_slice(),
        nix::unistd::UnlinkatFlags::NoRemoveDir,
    );
    let within = nix::sys::stat::fstat(&directory)?;
    // Made anew or not at all: nothing to take away when it fails.
    let opened = nix::fcntl::openat(
        &directory,
        staged.as_slice(),
        nix::fcntl::OFlag::O_WRONLY
            | nix::fcntl::OFlag::O_CREAT
            | nix::fcntl::OFlag::O_EXCL
            | nix::fcntl::OFlag::O_NOFOLLOW
            | nix::fcntl::OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::from_bits_truncate(0o600),
    )?;
    let mut made = Staged {
        wrote: crate::told::Wrote::default(),
        name: name.to_vec(),
        parent: parent.to_vec(),
        root: root.to_path_buf(),
        within: (within.st_dev, within.st_ino),
        directory: Some(std::sync::Arc::new(directory)),
        staged,
        handle: None,
        placed: false,
    };
    let mut handle = std::fs::File::from(opened);
    if let Some(owner) = &owner {
        std::os::unix::fs::fchown(&handle, Some(owner.identity.uid), Some(owner.identity.gid))?;
    }
    handle.set_permissions(std::fs::Permissions::from_mode(mode))?;
    handle.write_all(&file.bytes)?;
    if durable == Durable::Now {
        handle.sync_all()?;
    }
    made.wrote = crate::told::Wrote::of(&file.path, &nix::sys::stat::fstat(&handle)?, &file.bytes);
    made.handle = Some(handle);
    Ok(made)
}

impl Machine {
    pub fn resume(mut handoff: Handoff) -> Arc<Self> {
        // The reporters of the kept commands are init's children too: known,
        // never strangers.
        let reporters: Vec<i32> = handoff
            .execs
            .iter()
            .map(|exec| exec.reporter)
            .filter(|reporter| *reporter > 0)
            .collect();
        let children = Children::start(
            handoff
                .command
                .iter()
                .map(|command| (command.pid, command.ended))
                .chain(
                    handoff
                        .services
                        .iter()
                        .filter_map(|service| Some((service.pid?, service.ended))),
                )
                .chain(reporters.iter().map(|reporter| (*reporter, None))),
        );
        crate::exec::take_up(std::mem::take(&mut handoff.execs));
        let command = handoff.command.and_then(|command| {
            Some(Running {
                pid: command.pid,
                pidfd: adopt(command.pidfd)?,
                output: adopt(command.output)?,
                errors: adopt(command.errors)?,
            })
        });
        let last = handoff
            .last_end
            .filter(|_| handoff.ends > 0)
            .map(|status| (handoff.ends, Ending::of(status), handoff.last_end_goes_off));
        let known = crate::nets::Known::taken_or_rebuilt(
            handoff.nets.take(),
            handoff.begun.as_ref().map_or(&[][..], |begun| &begun.nets),
        );
        let machine = Arc::new(Self {
            told: Told::new(last, handoff.heard, handoff.asked),
            state: Mutex::new(State {
                begun: handoff.begun,
                known,
                dropped: handoff.dropped,
                marks: handoff
                    .marks
                    .iter()
                    .map(|mark| {
                        (
                            mark.at.clone(),
                            disks::Mark {
                                id: mark.id,
                                disk: mark.disk,
                            },
                        )
                    })
                    .collect(),
                mounted: handoff.mounted,
                stopping: handoff.stopping,
                runs: handoff.runs,
                command: None,
                unanswered: None,
            }),
            services: Services::new(
                Path::new(services::FILES),
                Path::new(services::SOCKETS),
                Arc::clone(&children),
            ),
            serial: tokio::sync::Mutex::new(()),
            tellings: Arc::default(),
            log: Log::new(handoff.lines),
            children,
            ends: watch::channel(0).0,
            waiting: Waiting::new(),
            stop_asked: watch::channel(handoff.stopping).0,
        });
        let begun = machine
            .state()
            .begun
            .as_ref()
            .map(|begun| begun.machine.clone());
        if let Some(name) = begun {
            machine.services.resume(&handoff.services, &name);
        }
        match (command, handoff.unanswered) {
            (Some(running), _) => machine.watch(running, Ran::Before),
            (None, Some(status)) => {
                let answering = Arc::clone(&machine);
                let counting = match handoff.unanswered_counted {
                    true => Counting::Counted,
                    false => Counting::New,
                };
                tokio::spawn(async move {
                    answering.ended(Ending::of(status), counting).await;
                });
            }
            (None, None) => machine.unfinished(
                &handoff
                    .services
                    .iter()
                    .filter_map(|service| service.pid)
                    .chain(reporters.iter().copied())
                    .collect::<Vec<_>>(),
            ),
        }
        machine
    }

    #[cfg(test)]
    fn booted(handoff: Handoff) -> Arc<Self> {
        let begun = handoff.begun.clone();
        let machine = Self::resume(Handoff {
            begun: None,
            ..handoff
        });
        machine.state().begun = begun;
        machine
    }

    pub fn service(self: &Arc<Self>) -> InitServer<Service> {
        InitServer::new(Service(Arc::clone(self)))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the next library is handed; the kept commands only when
    /// `takes_execs` (else they end with this library, as their descriptors
    /// close).
    pub async fn hand_off(&self, takes_execs: bool) -> Handoff {
        // A begin waiting for a net's device gives up, so that the next
        // library is handed the machine at once; its caller is answered
        // ABORTED and tells the next library again.
        self.newer_word();
        let until = tokio::time::Instant::now() + HANDING;
        let _serial = match tokio::time::timeout_at(until, self.serial.lock()).await {
            Ok(serial) => Some(serial),
            Err(_) => {
                tracing::warn!(
                    "the machine stayed busy for {}s; init hands off without waiting for it",
                    HANDING.as_secs()
                );
                None
            }
        };
        // The kept commands first, while init's reaper still runs: each
        // session stops between two reads and gives its descriptors back.
        let execs = match takes_execs {
            true => crate::exec::hand_off().await,
            false => Vec::new(),
        };
        // Every field is named: one added to the machine or its state is
        // handed below, or said here not to be, before init builds.
        let Machine {
            told,
            state,
            services,
            serial: _,
            tellings: _,
            log,
            children,
            ends: _,
            waiting: _,
            stop_asked: _,
        } = self;
        let seen = children.hand_off();
        let ended = |pid: i32| seen.get(&pid).copied().flatten();
        let mut state = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let State {
            begun,
            known,
            dropped,
            mounted,
            marks,
            stopping,
            runs,
            command,
            unanswered,
        } = &mut *state;
        let command = command.take().map(|running| handoff::Command {
            pid: running.pid,
            ended: ended(running.pid),
            pidfd: running.pidfd.into_raw_fd(),
            output: running.output.into_raw_fd(),
            errors: running.errors.into_raw_fd(),
        });
        Handoff {
            begun: begun.clone(),
            dropped: *dropped,
            command,
            lines: log.kept(),
            mounted: mounted.clone(),
            marks: marks
                .iter()
                .map(|(at, mark)| crate::handoff::Mark {
                    at: at.clone(),
                    id: mark.id,
                    disk: mark.disk,
                })
                .collect(),
            stopping: *stopping,
            runs: *runs,
            unanswered: unanswered.map(Ending::status),
            services: services.hand_off(ended),
            ends: told.number(),
            last_end: told.last.borrow().map(|(_, ending, _)| ending.status()),
            last_end_goes_off: told.last.borrow().is_some_and(|(_, _, goes_off)| goes_off),
            asked: told.asked(),
            unanswered_counted: true,
            nets: Some(known.handed()),
            execs,
            heard: *told.heard.borrow(),
        }
    }

    pub fn world(&self) -> Option<OwnedFd> {
        self.state()
            .command
            .as_ref()
            .and_then(|running| running.pidfd.try_clone().ok())
    }

    pub async fn fit(self: Arc<Self>) {
        let mut fitting = match disks::Fitting::open() {
            Ok(fitting) => fitting,
            Err(error) => {
                tracing::warn!(%error, "cannot watch the disks grow");
                return;
            }
        };
        let mut every = tokio::time::interval(FIT);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let _serial = self.serial.lock().await;
            let disks: Vec<disks::Mounted> = {
                let state = self.state();
                if state.stopping || !state.dropped {
                    Vec::new()
                } else {
                    std::iter::once(disks::Mounted::boot())
                        .chain(state.mounted.iter().map(|mount| disks::Mounted {
                            block: mount.block.clone(),
                            at: PathBuf::from(&mount.at),
                        }))
                        .collect()
                }
            };
            match tokio::task::spawn_blocking(move || {
                fitting.fit(&disks);
                fitting
            })
            .await
            {
                Ok(fitted) => fitting = fitted,
                Err(error) => {
                    tracing::warn!(%error, "the disks are no longer watched");
                    return;
                }
            }
        }
    }

    pub fn pid(&self) -> Option<i32> {
        self.state().command.as_ref().map(|running| running.pid)
    }

    pub fn waiting(&self) -> Arc<Waiting> {
        Arc::clone(&self.waiting)
    }

    pub fn place(&self) -> Result<files::Place, Status> {
        let (dropped, pid, user) = {
            let state = self.state();
            let user = state
                .begun
                .as_ref()
                .and_then(|begun| begun.run.as_ref())
                .and_then(|run| run.user.clone());
            (
                state.dropped,
                state.command.as_ref().map(|running| running.pid),
                user,
            )
        };
        if !dropped {
            return Err(files::not_begun());
        }
        let root = pid.map_or_else(
            || PathBuf::from("/"),
            |pid| PathBuf::from(format!("/proc/{pid}/root")),
        );
        let root = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
            .open(&root)
            .map(OwnedFd::from)
            .map_err(|error| internal(format!("cannot open the machine's root: {error}")))?;
        let user =
            users::find(Path::new("/"), user.as_deref()).map_err(|users::NoSuchUser(user)| {
                internal(format!("the machine has no user {user}"))
            })?;
        Ok(files::Place::new(
            root,
            files::User {
                name: user.name,
                uid: user.identity.uid,
                gid: user.identity.gid,
                groups: user.identity.groups,
                home: user.home.as_os_str().as_bytes().to_vec(),
            },
        ))
    }

    pub fn variables(&self) -> Variables {
        self.state()
            .begun
            .as_ref()
            .map(|begun| settable(begun.env.clone()).0)
            .unwrap_or_default()
    }

    fn watch(self: &Arc<Self>, running: Running, ran: Ran) {
        let pid = running.pid;
        let reads = [
            (Stream::Output, running.output.try_clone()),
            (Stream::Errors, running.errors.try_clone()),
        ];
        {
            let mut state = self.state();
            if ran == Ran::Now {
                if self.children.handed() {
                    // SAFETY: kill takes plain numbers; init no longer reaps, so the pid is still the command's.
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                    tracing::warn!(
                        pid,
                        "the command started as init handed off and is ended; the next library starts it"
                    );
                    return;
                }
                state.runs += 1;
                state.unanswered = None;
            }
            state.command = Some(running);
        }
        for (stream, read) in reads {
            match read.and_then(|read| log::pump(Arc::clone(&self.log), stream, read)) {
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "cannot read what the command writes"),
            }
        }
        let machine = Arc::clone(self);
        tokio::spawn(async move {
            let status = machine.children.wait(pid).await;
            machine.ended(Ending::of(status), Counting::New).await;
        });
    }

    /// Counts a newer word for the machine (a begin, a stop, a hand-off): a
    /// begin in flight, waiting for a net's device, gives up at once.
    fn newer_word(&self) -> u64 {
        self.tellings
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1)
    }

    /// Begins as `request` says, in a task of its own: a begin runs to its
    /// end, with the machine's serial held and what it did written back,
    /// also when its caller has given it up, so that nothing of it is ever
    /// applied after a newer telling. One that a newer telling overtakes
    /// while it waits for a net's device gives up and applies nothing more.
    async fn begin(self: &Arc<Self>, request: BeginRequest) -> Result<BeginAnswer, Status> {
        self.in_turn(move |machine, newer| async move { machine.begin_now(request, newer).await })
            .await
    }

    /// Runs `work` in its turn, as the newest word for now: in a task of its
    /// own, with the machine's serial held until it ends, whether or not its
    /// caller still waits. A word that came after it (Newer) makes it give
    /// up; one that came before it ran makes it run not at all.
    async fn in_turn<T, Work, Done>(self: &Arc<Self>, work: Work) -> Result<T, Status>
    where
        T: Send + 'static,
        Work: FnOnce(Arc<Self>, Newer) -> Done + Send + 'static,
        Done: std::future::Future<Output = Result<T, Status>> + Send,
    {
        let newer = Newer {
            mine: self.newer_word(),
            tellings: Arc::clone(&self.tellings),
        };
        let machine = Arc::clone(self);
        tokio::spawn(async move {
            let _serial = machine.serial.lock().await;
            if newer.came() {
                return Err(superseded());
            }
            work(Arc::clone(&machine), newer).await
        })
        .await
        .unwrap_or_else(|error| Err(internal(io::Error::other(error))))
    }

    async fn begin_now(
        self: &Arc<Self>,
        mut request: BeginRequest,
        newer: Newer,
    ) -> Result<BeginAnswer, Status> {
        let (dropped, mounted, marks, stopping, known, before, earlier) = {
            let state = self.state();
            (
                state.dropped,
                state.mounted.clone(),
                state.marks.clone(),
                state.stopping,
                state.known.clone(),
                state.begun.as_ref().map(|begun| {
                    crate::hostname::chosen(begun.name.as_deref(), &begun.machine).to_owned()
                }),
                state
                    .begun
                    .as_ref()
                    .map(|begun| begun.files.clone())
                    .unwrap_or_default(),
            )
        };
        if stopping {
            return Err(Status::unavailable("the machine is stopping"));
        }
        StopSignal::of(&request).map_err(|error| Status::invalid_argument(error.to_string()))?;
        // A local boot or restore carries a one-use time and entropy sample.
        // Keep it out of the saved request and later handoffs.
        if let Some(wake) = request.wake.take() {
            crate::comeback::wake(wake).map_err(internal)?;
            if dropped && request.nets.iter().all(|net| net.name_servers.is_empty()) {
                known.clear_name_servers(Path::new("/")).map_err(internal)?;
            }
        }
        let wanted: Vec<Mount> = request
            .mounts
            .iter()
            .filter(|mount| !mounted.contains(mount))
            .cloned()
            .collect();
        let gone: Vec<Mount> = mounted
            .iter()
            .filter(|mount| !request.mounts.contains(mount))
            .cloned()
            .collect();
        let kept: Vec<Mount> = mounted
            .iter()
            .filter(|mount| request.mounts.contains(mount))
            .cloned()
            .collect();
        let files = request.files.clone();
        let nets = request.nets.clone();
        let host = crate::hostname::chosen(request.name.as_deref(), &request.machine).to_owned();
        let changed = tokio::task::spawn_blocking(move || {
            let mut changed = Changed {
                known,
                dropped,
                mounted: Vec::new(),
                marked: Vec::new(),
                unmounted: Vec::new(),
            };
            let mounts = Mounts {
                kept,
                wanted,
                gone,
                marks,
            };
            let done = changed.make(
                mounts,
                Telling {
                    files: &files,
                    earlier: &earlier,
                },
                &nets,
                &host,
                before.as_deref(),
                &|| newer.came(),
            );
            (changed, done)
        })
        .await
        .map_err(internal)?;
        let newly = {
            let mut state = self.state();
            let (changed, done) = changed;
            state.dropped = changed.dropped;
            state.known = changed.known;
            state
                .mounted
                .retain(|mount| !changed.unmounted.contains(mount));
            state
                .marks
                .retain(|at, _| !changed.unmounted.iter().any(|mount| mount.at == *at));
            state.mounted.extend(changed.mounted);
            state.marks.extend(changed.marked);
            done.map_err(|unmade| match unmade {
                Unmade::Busy { block, at } => virtax_guest_program::failure(
                    tonic::Code::FailedPrecondition,
                    format!("the disk {block} at {at} is in use inside the machine"),
                    "virtax.init.DiskBusy",
                    &virtax_init_proto::init::DiskBusy { block, at },
                ),
                Unmade::NoInterface(net) => Status::failed_precondition(format!(
                    "the machine has no interface for the net {net} yet"
                )),
                Unmade::Superseded => superseded(),
                Unmade::Io(error) => internal(error),
            })?;
            if made_from_another(state.begun.as_ref(), &request) {
                self.told.forget();
            }
            state.begun = Some(request.clone());
            state.runs == 0
        };
        self.services.keep(&request.services, &request.machine);
        if newly {
            self.run().await;
        }
        let (_, unset) = settable(request.env.clone());
        for variable in &unset {
            tracing::warn!(%variable, "a variable is not set");
        }
        Ok(BeginAnswer {
            began: request.machine,
            unset: unset.iter().map(ToString::to_string).collect(),
        })
    }

    fn cannot_start(self: &Arc<Self>) {
        {
            let mut state = self.state();
            if self.children.handed() {
                return;
            }
            state.runs += 1;
            state.unanswered = Some(Ending::Code(127));
            self.told
                .record(Ending::Code(127), goes_off(&state, Ending::Code(127)));
        }
        let machine = Arc::clone(self);
        tokio::spawn(async move {
            machine.ended(Ending::Code(127), Counting::Counted).await;
        });
    }

    async fn run(self: &Arc<Self>) {
        let begun = {
            let state = self.state();
            state.begun.clone().filter(|_| !self.children.handed())
        };
        let Some(begun) = begun else {
            return;
        };
        match crate::locale::ensure(Path::new("/")) {
            Ok(crate::locale::Wrote::Nothing) => {}
            Ok(wrote) => tracing::info!(?wrote, "the image is given the locale C.UTF-8"),
            Err(error) => tracing::warn!(%error, "cannot give the image a locale"),
        }
        let machine = Arc::clone(self);
        let started = tokio::task::spawn_blocking(move || machine.start(&begun))
            .await
            .unwrap_or_else(|error| Err(io::Error::other(error)));
        match started {
            Ok(running) => self.watch(running, Ran::Now),
            Err(_) if self.children.handed() => {
                tracing::info!("the start is left to the next library");
            }
            Err(error) => {
                self.log.write(
                    Stream::Errors,
                    format!("cannot run the command: {error}").as_bytes(),
                );
                self.cannot_start();
            }
        }
    }

    fn start(&self, begun: &BeginRequest) -> io::Result<Running> {
        let run = begun.run.clone().unwrap_or_default();
        let user = users::find(Path::new("/"), run.user.as_deref()).map_err(
            |users::NoSuchUser(user)| io::Error::other(format!("the machine has no user {user}")),
        )?;
        let (machine, _) = settable(begun.env.clone());
        let host = crate::hostname::chosen(begun.name.as_deref(), &begun.machine);
        let variables = environment::of_the_command(&machine, &user, host);
        if user.identity.uid != 0 {
            runtime_directory(&user)?;
        }
        let command: Vec<String> = run.command.iter().chain(&run.args).cloned().collect();
        let cwd = PathBuf::from(run.workdir.as_deref().unwrap_or("/"));
        working_directory_in(Path::new("/"), &cwd)?;
        let (output, output_end) = pipe()?;
        let (errors, errors_end) = pipe()?;
        let plan = plan(
            &command,
            &variables,
            &cwd,
            user,
            Stdio::Logged {
                output: output_end,
                errors: errors_end,
            },
        )?;
        let (pid, pidfd) = self
            .children
            .spawn(|| spawn::command(&plan).map(|started| (started.pid, started.pidfd)))?;
        drop(plan);
        tracing::info!(pid, command = ?command, "the command runs");
        Ok(Running {
            pid,
            pidfd,
            output,
            errors,
        })
    }

    fn unfinished(self: &Arc<Self>, known: &[i32]) {
        let (runs, policy) = {
            let state = self.state();
            if state.begun.is_none() || state.stopping {
                return;
            }
            (state.runs, policy(&state))
        };
        let first = runs == 0;
        if !first && policy == WhenItEnds::RestartOnFailure {
            tracing::warn!(
                "the previous library handed over a command that had ended without saying how; whether it failed cannot be told, so it is not started again"
            );
            return;
        }
        let strangers = strangers(known);
        if !strangers.is_empty() {
            let said = match first {
                true => format!(
                    "the previous library handed over a machine whose first run had not finished, and init has children it was not told of (pids {strangers:?}): the command may still be starting, so it is not started"
                ),
                false => format!(
                    "the previous library handed over a command that had ended without saying how, and init has children it was not told of (pids {strangers:?}): the command may still be starting, so it is neither started again nor is the machine stopped"
                ),
            };
            tracing::warn!("{said}");
            self.log.write(Stream::Errors, said.as_bytes());
            return;
        }
        let machine = Arc::clone(self);
        match first {
            true => {
                tracing::info!(
                    "the previous library handed over a machine whose first run had not finished"
                );
                tokio::spawn(async move {
                    let _serial = machine.serial.lock().await;
                    let still = {
                        let state = machine.state();
                        state.begun.is_some()
                            && !state.stopping
                            && !machine.children.handed()
                            && state.runs == 0
                            && state.command.is_none()
                    };
                    if still {
                        machine.run().await;
                    }
                });
            }
            false => {
                tracing::info!(
                    ?policy,
                    "the previous library handed over a command that had ended without saying how"
                );
                tokio::spawn(async move {
                    machine.ended(Ending::Code(0), Counting::Unknown).await;
                });
            }
        }
    }

    async fn ended(self: &Arc<Self>, ending: Ending, counting: Counting) {
        let (policy, number) = {
            let mut state = self.state();
            let number = match counting {
                Counting::New => Some(self.told.record(ending, goes_off(&state, ending))),
                Counting::Counted => Some(self.told.number()),
                Counting::Unknown => None,
            };
            state.command = None;
            let policy = policy(&state);
            let policy = (!state.stopping).then_some(policy);
            if policy.is_some() {
                state.unanswered = Some(ending);
            }
            (policy, number)
        };
        self.ends.send_modify(|ends| *ends += 1);
        tracing::info!(?ending, "the command ended");
        let Some(policy) = policy else {
            return;
        };
        let again = match (ending.asked(), policy) {
            (Some(off), _) => Err(off),
            (None, WhenItEnds::Restart) => Ok(()),
            (None, WhenItEnds::RestartOnFailure) if ending.failed() => Ok(()),
            (None, WhenItEnds::RestartOnFailure | WhenItEnds::Stop) => Err(disks::Off::PowerOff),
        };
        match again {
            Ok(()) => {
                tokio::time::sleep(AGAIN).await;
                let _serial = self.serial.lock().await;
                let again = {
                    let state = self.state();
                    !state.stopping && !self.children.handed()
                };
                if again {
                    Box::pin(self.run()).await;
                }
            }
            Err(off) => {
                let off_already = || {
                    let state = self.state();
                    state.stopping || self.children.handed()
                };
                // Only an end after which the machine goes off is held for:
                // the worker reports that one alone. The hold is waited
                // for before the machine's serial is taken, so a stop asked
                // meanwhile is answered at once and ends the hold.
                if let (Some(number), disks::Off::PowerOff) = (number, off) {
                    if off_already() {
                        return;
                    }
                    self.hold(number).await;
                }
                // Going off is a newer word: a begin left waiting for a
                // net's device gives up, and does not hold the power-off for
                // its patience.
                self.newer_word();
                let _serial = self.serial.lock().await;
                if off_already() {
                    return;
                }
                tracing::info!(?off, "the machine goes off");
                let _ = self.release().await;
                disks::turn(off);
            }
        }
    }

    /// Holds a machine going off because its command ended until a worker
    /// that asks has heard of that end, at most HOLD. A machine whose worker
    /// does not ask is not held.
    async fn hold(&self, number: u64) {
        let mut stop_asked = self.stop_asked.subscribe();
        let held = tokio::select! {
            held = self.told.held(number) => held,
            _ = stop_asked.wait_for(|asked| *asked) => return,
        };
        if held == Held::NotTaken {
            let said = format!(
                "the worker did not take how the command ended within {}s; the machine goes off",
                HOLD.as_secs()
            );
            tracing::warn!("{said}");
            self.log.write(Stream::Errors, said.as_bytes());
        }
    }

    async fn release(&self) -> bool {
        let left = self.services.stop().await;
        for service in &left {
            let said = format!(
                "the guest service {service} did not end within {}s of SIGKILL; the disks are let go without it",
                KILLED.as_secs()
            );
            self.log.write(Stream::Errors, said.as_bytes());
        }
        let (mounted, marks) = {
            let mut state = self.state();
            state.stopping = true;
            (state.mounted.clone(), state.marks.clone())
        };
        let dropped = self.state().dropped;
        let released = tokio::task::spawn_blocking(move || {
            nix::unistd::sync();
            for mount in mounted.iter().rev() {
                let mark = marks.get(&mount.at).map(|mark| mark.id);
                if let Err(error) = disks::let_go(Path::new(&mount.at), mark) {
                    // What was written before the stop is written out by the
                    // sync above; the disk is not made read-only.
                    tracing::warn!(at = %mount.at, %error, "a disk cannot be let go by its way: it stays writable until the machine ends");
                }
            }
            if dropped && let Err(error) = disks::let_go(Path::new("/"), None) {
                tracing::warn!(%error, "cannot let go of the boot disk");
            }
        })
        .await;
        if let Err(error) = released {
            tracing::error!(%error, "cannot let go of the disks");
        }
        left.is_empty()
    }

    async fn stop(&self, grace: f64) -> StopAnswer {
        self.stop_asked.send_replace(true);
        self.newer_word();
        let _serial = self.serial.lock().await;
        let (pid, signal) = {
            let mut state = self.state();
            state.stopping = true;
            let signal = state
                .begun
                .as_ref()
                .and_then(|begun| StopSignal::of(begun).ok())
                .unwrap_or(StopSignal::TERM);
            (state.command.as_ref().map(|running| running.pid), signal)
        };
        let mut whole = true;
        if let Some(pid) = pid {
            let mut ends = self.ends.subscribe();
            let gone = |machine: &Self| machine.state().command.is_none();
            // SAFETY: kill takes plain numbers.
            unsafe { libc::kill(pid, signal.number()) };
            let pid = nix::unistd::Pid::from_raw(pid);
            let grace = Duration::try_from_secs_f64(grace).unwrap_or_default();
            let waited = tokio::time::timeout(grace, async {
                while !gone(self) {
                    if ends.changed().await.is_err() {
                        return;
                    }
                }
            })
            .await;
            if waited.is_err() {
                let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
                let killed = tokio::time::timeout(KILLED, async {
                    while !gone(self) {
                        if ends.changed().await.is_err() {
                            return;
                        }
                    }
                })
                .await;
                if killed.is_err() {
                    let said = format!(
                        "the command (pid {pid}) did not end within {}s of SIGKILL; the disks are let go without it",
                        KILLED.as_secs()
                    );
                    tracing::warn!("{said}");
                    self.log.write(Stream::Errors, said.as_bytes());
                    whole = false;
                }
            }
        }
        whole &= self.release().await;
        StopAnswer { stopped: whole }
    }

    fn logs(&self, request: &LogsRequest) -> BoxStream<Line> {
        let (lines, mut following) = self.log.read(request.tail);
        let follow = request.follow.unwrap_or(false);
        let (send, receive) = tokio::sync::mpsc::channel(256);
        tokio::spawn(async move {
            for line in lines {
                if send.send(Ok(line)).await.is_err() {
                    return;
                }
            }
            if !follow {
                return;
            }
            loop {
                match following.recv().await {
                    Ok(line) => {
                        if send.send(Ok(line)).await.is_err() {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        Box::pin(ReceiverStream::new(receive))
    }
}

pub struct Service(Arc<Machine>);

#[tonic::async_trait]
impl Init for Service {
    async fn begin(&self, request: Request<BeginRequest>) -> Result<Response<BeginAnswer>, Status> {
        self.0.begin(request.into_inner()).await.map(Response::new)
    }

    async fn exec(
        &self,
        request: Request<Streaming<ExecRequest>>,
    ) -> Result<Response<BoxStream<Written>>, Status> {
        crate::exec::exec(Arc::clone(&self.0), request.into_inner())
            .await
            .map(Response::new)
    }

    async fn join(
        &self,
        request: Request<Streaming<JoinRequest>>,
    ) -> Result<Response<BoxStream<Written>>, Status> {
        crate::exec::join(request.into_inner())
            .await
            .map(Response::new)
    }

    async fn tunnel(
        &self,
        request: Request<Streaming<TunnelRequest>>,
    ) -> Result<Response<BoxStream<Chunk>>, Status> {
        crate::tunnel::tunnel(&self.0, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn listen(
        &self,
        request: Request<ListenRequest>,
    ) -> Result<Response<BoxStream<ListenAnswer>>, Status> {
        crate::tunnel::listen(&self.0, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn accept(
        &self,
        request: Request<Streaming<AcceptRequest>>,
    ) -> Result<Response<BoxStream<Chunk>>, Status> {
        crate::tunnel::accept(&self.0, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn logs(
        &self,
        request: Request<LogsRequest>,
    ) -> Result<Response<BoxStream<Line>>, Status> {
        Ok(Response::new(self.0.logs(request.get_ref())))
    }

    async fn call(
        &self,
        request: Request<Streaming<CallRequest>>,
    ) -> Result<Response<BoxStream<virtax_init_proto::init::Chunk>>, Status> {
        self.0.services.call(request.into_inner()).await
    }

    async fn told(&self, request: Request<ToldRequest>) -> Result<Response<ToldAnswer>, Status> {
        let moment = Hook::try_from(request.get_ref().moment)
            .map_err(|_| Status::invalid_argument("no such moment"))?;
        Ok(Response::new(self.0.services.told(moment).await))
    }

    async fn stop(&self, request: Request<StopRequest>) -> Result<Response<StopAnswer>, Status> {
        Ok(Response::new(self.0.stop(request.get_ref().grace).await))
    }

    async fn ended(
        &self,
        request: Request<virtax_init_proto::init::EndedRequest>,
    ) -> Result<Response<virtax_init_proto::init::EndedAnswer>, Status> {
        Ok(Response::new(
            self.0.told.answer(request.get_ref().after).await,
        ))
    }

    async fn forget(
        &self,
        request: Request<virtax_init_proto::init::ForgetRequest>,
    ) -> Result<Response<virtax_init_proto::init::ForgetAnswer>, Status> {
        crate::exec::forget(request.into_inner().exec).map(Response::new)
    }
}

#[cfg(test)]
mod ending;

#[cfg(test)]
mod writing {
    use std::os::unix::fs::MetadataExt;

    use super::*;

    fn file(path: &str, bytes: &[u8], mode: Option<u32>) -> virtax_init_proto::init::File {
        virtax_init_proto::init::File {
            path: path.into(),
            bytes: bytes.to_vec(),
            mode,
            user: None,
        }
    }

    #[test]
    fn a_file_is_only_ever_seen_whole_and_with_its_own_mode() {
        let root = tempfile::tempdir().unwrap();
        write_file(
            root.path(),
            &file("/run/secrets/token", b"first", Some(0o600)),
        )
        .unwrap();
        let path = root.path().join("run/secrets/token");
        let first = std::fs::metadata(&path).unwrap();
        assert_eq!(first.mode() & 0o777, 0o600);
        assert_eq!(std::fs::read(&path).unwrap(), b"first");

        write_file(
            root.path(),
            &file("/run/secrets/token", b"second", Some(0o600)),
        )
        .unwrap();
        let second = std::fs::metadata(&path).unwrap();
        assert_ne!(
            first.ino(),
            second.ino(),
            "a rewrite replaces the file at once"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        let left: Vec<_> = std::fs::read_dir(root.path().join("run/secrets"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("token")]);
    }

    #[test]
    fn a_file_whose_way_runs_through_a_link_someone_else_put_there_is_not_written() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("home/ada")).unwrap();
        std::fs::create_dir(root.path().join("etc")).unwrap();
        std::os::unix::fs::symlink("../../etc", root.path().join("home/ada/.config")).unwrap();
        let refused = write_file(
            root.path(),
            &file("/home/ada/.config/token", b"secret", Some(0o600)),
        )
        .expect_err("the way cannot be trusted");
        assert_eq!(
            refused.to_string(),
            "the file /home/ada/.config/token is not written: the way to /home/ada/.config \
             cannot be trusted: /home/ada/.config is a link in a directory someone other than \
             root can change"
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("etc")).unwrap().count(),
            0
        );
    }

    /// The session's user of the race below, and how many times init writes.
    const NOBODY: (u32, u32) = (65534, 65534);
    const RACE_ROUNDS: usize = 3000;
    const RACE_FOR: std::time::Duration = std::time::Duration::from_secs(3);

    /// Turns `.config` from a directory into a link to `etc` and back, as fast
    /// as it can, until told to stop.
    const ATTACKER: &str = r#"
import itertools, os, sys
home, stop, started = sys.argv[1:4]
config = os.path.join(home, ".config")
for turn in itertools.count():
    if turn == 1:
        open(started, "w").close()
    if os.path.exists(stop):
        break
    try:
        if os.path.islink(config):
            os.unlink(config)
        elif os.path.exists(config):
            os.rename(config, os.path.join(home, "moved-%d" % turn))
    except OSError:
        pass
    try:
        if turn % 2:
            os.symlink("../../etc", config)
        else:
            os.mkdir(config)
    except OSError:
        pass
"#;

    #[test]
    #[ignore = "needs root: ./check runs it with sudo"]
    fn as_root_a_user_racing_the_way_to_a_file_never_has_it_written_elsewhere() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::process::CommandExt;
        assert_eq!(
            std::fs::metadata("/proc/self").unwrap().uid(),
            0,
            "the test acts as two users, so it runs as root"
        );
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let home = root.path().join("home/nobody");
        std::fs::create_dir_all(&home).unwrap();
        std::os::unix::fs::chown(&home, Some(NOBODY.0), Some(NOBODY.1)).unwrap();
        std::fs::create_dir(root.path().join("etc")).unwrap();
        let stop = root.path().join("stop");
        let mut attacker = std::process::Command::new("python3")
            .uid(NOBODY.0)
            .gid(NOBODY.1)
            .args([
                "-c".as_ref(),
                ATTACKER.as_ref(),
                home.as_os_str(),
                stop.as_os_str(),
                home.join("started").as_os_str(),
            ])
            .spawn()
            .unwrap();
        let waiting = std::time::Instant::now();
        while !home.join("started").exists() {
            assert!(
                waiting.elapsed() < std::time::Duration::from_secs(30),
                "the attacker starts"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let racing = std::time::Instant::now();
        let mut written = 0;
        let mut refused = 0;
        while written + refused < RACE_ROUNDS || racing.elapsed() < RACE_FOR {
            match write_file(
                root.path(),
                &file("/home/nobody/.config/token", b"secret", Some(0o600)),
            ) {
                Ok(_) => written += 1,
                Err(_) => refused += 1,
            }
        }
        std::fs::write(&stop, b"").unwrap();
        assert!(attacker.wait().unwrap().success());
        eprintln!(
            "{} rounds in {:?}: {written} written, {refused} refused",
            written + refused,
            racing.elapsed()
        );
        let leaked: Vec<_> = std::fs::read_dir(root.path().join("etc"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(
            leaked.is_empty(),
            "nothing is ever written through the link: {leaked:?}"
        );
    }

    /// An image may name a working directory none of its layers has (etcd's
    /// /var/lib/etcd): it is made, with what is missing on the way, 0755,
    /// as other runtimes make it; one that is there is left as it is.
    #[test]
    fn a_working_directory_the_image_has_not_is_made_and_one_it_has_is_left() {
        use std::os::unix::fs::MetadataExt;
        let root = tempfile::tempdir().unwrap();
        working_directory_in(root.path(), Path::new("/var/lib/etcd")).expect("it is made");
        for made in ["var", "var/lib", "var/lib/etcd"] {
            let seen = std::fs::metadata(root.path().join(made)).unwrap();
            assert!(seen.is_dir(), "{made}");
            assert_eq!(seen.mode() & 0o7777, 0o755, "{made}");
        }
        let kept = root.path().join("srv");
        std::fs::create_dir(&kept).unwrap();
        std::fs::set_permissions(&kept, std::fs::Permissions::from_mode(0o700)).unwrap();
        working_directory_in(root.path(), Path::new("/srv")).expect("one that is there");
        assert_eq!(std::fs::metadata(&kept).unwrap().mode() & 0o7777, 0o700);
        working_directory_in(root.path(), Path::new("/")).expect("the root itself");
    }

    #[test]
    fn a_working_directory_that_cannot_be_made_is_said() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("file"), b"").unwrap();
        let said = working_directory_in(root.path(), Path::new("/file"))
            .expect_err("a file is no working directory")
            .to_string();
        assert_eq!(said, "the working directory /file is not a directory");
        let said = working_directory_in(root.path(), Path::new("/file/below"))
            .expect_err("nothing can be made below a file")
            .to_string();
        assert!(said.starts_with("cannot "), "{said}");
        assert!(said.contains("/file/below"), "{said}");
        assert!(!root.path().join("file").is_dir());
    }

    /// A place that cannot be written, a file system mounted read-only: the
    /// working directory cannot be made there, and that is said.
    #[test]
    #[ignore = "run inside a mount namespace of its own by a_working_directory_on_a_read_only_place_is_said_in_a_namespace_of_its_own"]
    fn inside_a_working_directory_on_a_read_only_place_is_said() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Mount]);
        let root = tempfile::tempdir().unwrap();
        nix::mount::mount(
            Some("tmpfs"),
            root.path(),
            Some("tmpfs"),
            nix::mount::MsFlags::MS_RDONLY,
            None::<&str>,
        )
        .expect("a read-only tmpfs is mounted");
        let said = working_directory_in(root.path(), Path::new("/var/lib/etcd"))
            .expect_err("nothing can be made on a read-only place")
            .to_string();
        assert!(
            said.starts_with("cannot make the working directory /var/lib/etcd: ")
                && said.contains("Read-only file system"),
            "{said}"
        );
        assert!(!root.path().join("var").exists());
    }

    #[test]
    fn a_working_directory_on_a_read_only_place_is_said_in_a_namespace_of_its_own() {
        let mut child =
            crate::off_the_host::command("unshare", &[crate::off_the_host::Namespace::Mount])
                .args(["--map-root-user", "--mount"])
                .arg(std::env::current_exe().expect("the test's own program"))
                .args([
                    "--exact",
                    "machine::writing::inside_a_working_directory_on_a_read_only_place_is_said",
                    "--ignored",
                ])
                .stdout(std::process::Stdio::piped())
                .spawn()
                .expect("unshare runs");
        let mut said = String::new();
        std::io::Read::read_to_string(
            child.stdout.as_mut().expect("the child's output"),
            &mut said,
        )
        .expect("the child's output is read");
        let _ = child.wait();
        assert!(said.contains("test result: ok. 1 passed"), "{said}");
    }

    fn me() -> User {
        let this = std::fs::metadata("/proc/self").unwrap();
        User {
            name: String::from("me"),
            identity: crate::spawn::Identity {
                uid: this.uid(),
                gid: this.gid(),
                groups: Vec::new(),
            },
            home: PathBuf::from("/"),
        }
    }

    #[test]
    fn a_users_runtime_directory_is_theirs_alone() {
        let root = tempfile::tempdir().unwrap();
        let user = me();
        runtime_directory_in(root.path(), &user).unwrap();
        let made =
            std::fs::symlink_metadata(root.path().join(format!("run/user/{}", user.identity.uid)))
                .unwrap();
        assert!(made.is_dir());
        assert_eq!(made.mode() & 0o7777, 0o700);
        assert_eq!(made.uid(), user.identity.uid);
    }

    #[test]
    fn a_link_put_at_a_users_runtime_directory_is_refused_and_left_alone() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let user = me();
        let elsewhere = root.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        std::fs::set_permissions(&elsewhere, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(root.path().join("run/user")).unwrap();
        std::os::unix::fs::symlink(
            "../../elsewhere",
            root.path().join(format!("run/user/{}", user.identity.uid)),
        )
        .unwrap();
        runtime_directory_in(root.path(), &user).expect_err("a link is not followed");
        let left = std::fs::metadata(&elsewhere).unwrap();
        assert_eq!(
            left.mode() & 0o7777,
            0o755,
            "what the link points at is left alone"
        );
    }

    #[test]
    fn a_file_without_a_mode_is_readable_by_all() {
        let root = tempfile::tempdir().unwrap();
        write_file(root.path(), &file("/etc/motd", b"hello", None)).unwrap();
        let written = std::fs::metadata(root.path().join("etc/motd")).unwrap();
        assert_eq!(written.mode() & 0o777, 0o644);
    }
}

#[cfg(test)]
mod handed;

#[cfg(test)]
mod told;

#[cfg(test)]
mod turns;
