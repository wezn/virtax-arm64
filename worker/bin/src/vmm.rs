use std::future::Future;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use tonic::transport::Channel;
use virtax_program::telemetry::grpc::{GrpcClientService, measured_channel, orders_trace_mode};
use virtax_program::telemetry::{BatchKind, VmmBatch, VmmForwarder};
use virtax_vmm::vmm_client::VmmClient;

const STARTING: Duration = Duration::from_secs(20);
/// How long a vmm is given to exit once it is told to, before it is killed.
pub const ENDING: Duration = Duration::from_secs(10);
const _: () = assert!(
    virtax_vmm::STOPS_WITHIN.as_secs() < ENDING.as_secs(),
    "a vmm must end by itself before the worker kills it"
);
/// How long a vmm whose machine is stopped is given to exit: it has nothing
/// left to do, and exits at once.
pub const STOPPED: Duration = Duration::from_secs(1);

pub type Orders = VmmClient<GrpcClientService<Channel>>;

/// The vmm's orders as a plain gRPC client, for a call that passes a stream
/// on and must fail, not end, when that stream fails (virtax_program::passed).
pub fn orders_grpc(socket: &Path) -> tonic::client::Grpc<GrpcClientService<Channel>> {
    tonic::client::Grpc::new(measured_channel(
        virtax_program::unix_channel(socket),
        virtax_vmm::proto::METHODS,
        orders_trace_mode,
    ))
}

pub fn orders(socket: &Path) -> Orders {
    VmmClient::new(measured_channel(
        virtax_program::unix_channel(socket),
        virtax_vmm::proto::METHODS,
        orders_trace_mode,
    ))
}

pub fn spawn_telemetry_pump(
    mut orders: Orders,
    forwarder: VmmForwarder,
    socket: PathBuf,
    attached: Arc<Mutex<BTreeSet<PathBuf>>>,
) {
    {
        let mut guard = attached
            .lock()
            .expect("the attached vmm telemetry sockets are not poisoned");
        if !guard.insert(socket.clone()) {
            return;
        }
    }
    tokio::spawn(async move {
        let request = virtax_vmm::TelemetryRequest {
            traces: forwarder.traces(),
            logs: forwarder.logs(),
        };
        match orders.telemetry(request).await {
            Ok(response) => {
                let mut stream = response.into_inner();
                loop {
                    match stream.message().await {
                        Ok(Some(batch)) => {
                            let kind = match virtax_vmm::telemetry_batch::Kind::try_from(batch.kind)
                            {
                                Ok(virtax_vmm::telemetry_batch::Kind::Traces) => BatchKind::Traces,
                                Ok(virtax_vmm::telemetry_batch::Kind::Logs) => BatchKind::Logs,
                                Ok(virtax_vmm::telemetry_batch::Kind::Unspecified) | Err(_) => {
                                    continue;
                                }
                            };
                            forwarder.submit(VmmBatch {
                                kind,
                                bytes: batch.bytes,
                            });
                        }
                        Ok(None) => break,
                        Err(status) => {
                            tracing::debug!(
                                socket = %socket.display(),
                                %status,
                                "vmm telemetry stream ended"
                            );
                            break;
                        }
                    }
                }
            }
            Err(status) => {
                tracing::debug!(
                    socket = %socket.display(),
                    %status,
                    "vmm telemetry stream failed to open"
                );
            }
        }
        attached
            .lock()
            .expect("the attached vmm telemetry sockets are not poisoned")
            .remove(&socket);
    });
}

/// The vmms this worker is ending itself, by their sockets: a signal that
/// ends one of them is the worker's own.
static ENDED_HERE: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

/// The signals that ended vmms this worker did not end, by their sockets,
/// until the worker asks.
static SIGNALLED: Mutex<std::collections::BTreeMap<PathBuf, i32>> =
    Mutex::new(std::collections::BTreeMap::new());

/// The vmms this worker started in this run of it, by their sockets, with
/// the pid each was started as: kept until its process is waited for, so a
/// pid named here is never another process's.
static SPAWNED: Mutex<std::collections::BTreeMap<PathBuf, nix::unistd::Pid>> =
    Mutex::new(std::collections::BTreeMap::new());

/// How many tries in a row found each vmm there but not reached, by its
/// socket.
static UNREACHED: Mutex<std::collections::BTreeMap<PathBuf, u32>> =
    Mutex::new(std::collections::BTreeMap::new());

/// How many looks in a row found each vmm there but saying nothing of what
/// it holds, by its socket.
static SILENT_LOOKS: Mutex<std::collections::BTreeMap<PathBuf, u32>> =
    Mutex::new(std::collections::BTreeMap::new());

/// Notes one more look in a row that found the vmm of `socket` there but
/// saying nothing; how many there have been.
pub fn silent_look(socket: &Path) -> u32 {
    let mut silent = held(&SILENT_LOOKS);
    let looks = silent.entry(socket.to_owned()).or_default();
    *looks += 1;
    *looks
}

/// Forgets the looks that found the vmm of `socket` saying nothing: it said
/// what it holds, or it is gone.
pub fn answered_look(socket: &Path) {
    held(&SILENT_LOOKS).remove(socket);
}

/// How many looks in a row found the vmm of `socket` there but saying
/// nothing.
pub fn silent_looks(socket: &Path) -> u32 {
    held(&SILENT_LOOKS).get(socket).copied().unwrap_or(0)
}

/// How many tries in a row may find a vmm there but taking no connection
/// before the worker ends it by the pid it started it as.
pub const UNREACHED_TRIES: u32 = 3;

fn held<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub trait Processes: Send + Sync + 'static {
    fn spawn(&self, socket: &Path) -> anyhow::Result<()>;

    /// The signal, if any, that ended the vmm of `socket` without this
    /// worker sending it, as the host's OOM killer or a person's kill does:
    /// told once.
    fn signalled(&self, socket: &Path) -> Option<i32> {
        let _ = socket;
        None
    }

    /// Ends the vmm listening on `socket`, which is killed when it has not
    /// exited `within` that time.
    fn end(
        &self,
        socket: &Path,
        within: Duration,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Ends the vmm of `socket` as the worker asks it to, for good (a
    /// hibernation, a stop, a move away, a vmm kept for a machine that
    /// another takes or that no longer comes): its log goes with it once the
    /// vmm was ended here. One already gone keeps its log, the evidence of
    /// how it ended, as [`sweep_logs`] bounds.
    fn end_as_asked(
        &self,
        socket: &Path,
        within: Duration,
    ) -> impl Future<Output = anyhow::Result<()>> + Send {
        self.end(socket, within)
    }

    fn make_tap(&self, tap: &str) -> anyhow::Result<()>;

    fn remove_tap(&self, tap: &str);

    /// Whether the tap `tap` is on this host: what tells a worker without
    /// packet programs of its own that a net is here.
    fn has_tap(&self, tap: &str) -> bool {
        Path::new("/sys/class/net").join(tap).exists()
    }

    /// Where the vmms keep the assets they made, gained or were given.
    fn assets(&self) -> PathBuf {
        PathBuf::from(virtax_vmm::assets::CACHE)
    }
}

pub struct Program {
    pub program: PathBuf,
    pub blocks: PathBuf,
    pub assets: Option<PathBuf>,
}

impl Processes for Program {
    fn assets(&self) -> PathBuf {
        self.assets
            .clone()
            .unwrap_or_else(|| PathBuf::from(virtax_vmm::assets::CACHE))
    }

    fn spawn(&self, socket: &Path) -> anyhow::Result<()> {
        let log = {
            use std::os::unix::fs::OpenOptionsExt;
            // One left at its name is let go first, and a new one made: a
            // descriptor opened on the one left sees nothing of this vmm's.
            let log = log_of(socket);
            match std::fs::remove_file(&log) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(error.into());
                }
                _ => {}
            }
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&log)?
        };
        let mut command = tokio::process::Command::new(&self.program);
        command
            .arg("--orders")
            .arg(socket)
            .arg("--storage")
            .arg(&self.blocks)
            .args(
                self.assets
                    .iter()
                    .flat_map(|assets| [std::ffi::OsStr::new("--assets"), assets.as_os_str()]),
            )
            .env(
                "VIRTAX_LOG",
                std::env::var("VIRTAX_LOG").unwrap_or_else(|_| "info".into()),
            )
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        // SAFETY: setsid and crate::oom::set_own are async-signal-safe and touch nothing of the
        // parent's memory.
        unsafe {
            command.as_std_mut().pre_exec(|| {
                nix::unistd::setsid()?;
                crate::oom::set_own(crate::oom::VMM);
                Ok(())
            });
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("{} does not start", self.program.display()))?;
        if let Some(pid) = child.id() {
            crate::oom::said("a vmm", pid, crate::oom::VMM);
            if let Ok(pid) = i32::try_from(pid) {
                held(&SPAWNED).insert(socket.to_owned(), nix::unistd::Pid::from_raw(pid));
            }
        }
        let socket = socket.to_owned();
        tokio::spawn(async move {
            let ended = child.wait().await;
            held(&SPAWNED).remove(&socket);
            let ours = held(&ENDED_HERE).remove(&socket);
            let signal = ended
                .as_ref()
                .ok()
                .and_then(std::os::unix::process::ExitStatusExt::signal);
            match signal {
                Some(signal) if !ours => {
                    tracing::warn!(?ended, socket = %socket.display(), signal, "a vmm was ended by a signal this worker did not send");
                    held(&SIGNALLED).insert(socket, signal);
                }
                _ => tracing::info!(?ended, "a vmm ended"),
            }
        });
        Ok(())
    }

    fn signalled(&self, socket: &Path) -> Option<i32> {
        held(&SIGNALLED).remove(socket)
    }

    async fn end(&self, socket: &Path, within: Duration) -> anyhow::Result<()> {
        end(socket, within).await.map(|_| ())
    }

    async fn end_as_asked(&self, socket: &Path, within: Duration) -> anyhow::Result<()> {
        if end(socket, within).await? == Ended::Here {
            let log = log_of(socket);
            if let Err(error) = std::fs::remove_file(&log)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(log = %log.display(), %error, "the log of a vmm ended as asked stays");
            }
        }
        Ok(())
    }

    fn make_tap(&self, tap: &str) -> anyhow::Result<()> {
        make_tap(tap)
    }

    fn remove_tap(&self, tap: &str) {
        remove_tap(tap);
    }
}

/// Whether something listens on a vmm's socket: false only when the socket is
/// not there or its connection is refused, as when the process it belonged
/// to is gone. A vmm that is slow, busy or answers with an error listens.
pub fn listened(socket: &Path) -> bool {
    !matches!(
        reached(socket),
        Err(nix::errno::Errno::ENOENT | nix::errno::Errno::ECONNREFUSED)
    )
}

/// A connection to `socket` made without waiting: one whose listener takes
/// no more for now (a backlog full) fails at once rather than waiting.
fn reached(socket: &Path) -> Result<std::os::fd::OwnedFd, nix::errno::Errno> {
    use nix::sys::socket::{AddressFamily, SockFlag, SockType, UnixAddr, connect};
    let address = UnixAddr::new(socket)?;
    let stream = nix::sys::socket::socket(
        AddressFamily::Unix,
        SockType::Stream,
        SockFlag::SOCK_NONBLOCK | SockFlag::SOCK_CLOEXEC,
        None,
    )?;
    connect(std::os::fd::AsRawFd::as_raw_fd(&stream), &address)?;
    Ok(stream)
}

pub async fn connect(socket: &Path) -> anyhow::Result<Orders> {
    let started = Instant::now();
    while !socket.exists() {
        if started.elapsed() > STARTING {
            bail!("the vmm never listened on {}", socket.display());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(orders(socket))
}

fn peer(socket: &Path) -> anyhow::Result<nix::unistd::Pid> {
    let stream = reached(socket)
        .with_context(|| format!("the vmm at {} is not reached", socket.display()))?;
    let credentials =
        nix::sys::socket::getsockopt(&stream, nix::sys::socket::sockopt::PeerCredentials)?;
    Ok(nix::unistd::Pid::from_raw(credentials.pid()))
}

/// How a vmm the worker ended came to its end: ended here, or gone before
/// (nothing listened on its socket any more).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    Here,
    Gone,
    /// Ended by the pid it was started as, after it took no connection for
    /// [`UNREACHED_TRIES`] tries in a row: a fault, its log kept.
    Unreached,
}

pub(crate) async fn end(socket: &Path, within: Duration) -> anyhow::Result<Ended> {
    let pid = match peer(socket) {
        Ok(pid) => pid,
        // Only a socket nothing listens on is of a vmm gone: one that could
        // not be reached otherwise (a backlog full) is of a vmm still there,
        // which keeps its socket and is ended at a later try.
        Err(error) if !listened(socket) => {
            tracing::warn!("{error:#}");
            held(&UNREACHED).remove(socket);
            let _ = std::fs::remove_file(socket);
            return Ok(Ended::Gone);
        }
        Err(error) => return unreached(socket, within, error).await,
    };
    held(&UNREACHED).remove(socket);
    answered_look(socket);
    ended_by_its_pid(socket, pid, within).await?;
    tracing::info!(%pid, socket = %socket.display(), "a vmm is ended");
    Ok(Ended::Here)
}

/// A vmm there that took no connection to be ended (`error`): tried again,
/// and after [`UNREACHED_TRIES`] tries in a row ended by the pid this worker
/// started it as. One not started in this run of the worker (found after a
/// restart) has no pid known here: it is not ended, and every try says so.
async fn unreached(socket: &Path, within: Duration, error: anyhow::Error) -> anyhow::Result<Ended> {
    let tries = {
        let mut unreached = held(&UNREACHED);
        let tries = unreached.entry(socket.to_owned()).or_default();
        *tries += 1;
        *tries
    };
    if tries < UNREACHED_TRIES {
        return Err(error.context(format!(
            "the vmm is there but takes no connection to be ended ({tries} of {UNREACHED_TRIES} tries): it is tried again"
        )));
    }
    let Some(pid) = held(&SPAWNED).get(socket).copied() else {
        return Err(error.context(format!(
            "the vmm is there but has taken no connection to be ended for {tries} tries, and this run of the worker did not start it, so its pid is not known here: it is not ended, and it is tried again"
        )));
    };
    tracing::warn!(%pid, socket = %socket.display(), tries, "a vmm takes no connection: it is ended by the pid it was started as, and its log is kept");
    ended_by_its_pid(socket, pid, within).await?;
    held(&UNREACHED).remove(socket);
    Ok(Ended::Unreached)
}

/// How long a vmm killed is given to be gone: what a process killed takes
/// to unmap a large guest's memory and close its devices, seconds at most;
/// one there longer is held in the host's kernel.
pub const GONE_WITHIN: Duration = Duration::from_secs(10);

/// Whether the process `pid` is gone: the kernel has no such process. One
/// killed is still there as long as it is in the kernel, and as a zombie
/// until it is waited for: this worker waits for its own vmms at once, and
/// init for one an earlier run started.
fn gone(pid: nix::unistd::Pid) -> bool {
    nix::sys::signal::kill(pid, None) == Err(nix::errno::Errno::ESRCH)
}

/// Ends the process `pid`, the vmm of `socket`: asked, then killed if it is
/// still there `within` that time, and waited for until it is gone, for at
/// most [`GONE_WITHIN`]. Only once it is gone does its socket go: a vmm that
/// outlives its kill may still write what its machine had, so its end fails
/// and nothing of its machine is let go until it is gone.
async fn ended_by_its_pid(
    socket: &Path,
    pid: nix::unistd::Pid,
    within: Duration,
) -> anyhow::Result<()> {
    ended_by_its_pid_within(socket, pid, within, GONE_WITHIN).await
}

async fn ended_by_its_pid_within(
    socket: &Path,
    pid: nix::unistd::Pid,
    within: Duration,
    gone_within: Duration,
) -> anyhow::Result<()> {
    held(&ENDED_HERE).insert(socket.to_owned());
    match nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM) {
        Ok(()) => {}
        // Gone before it was asked: it ended of itself, nothing was sent, and
        // it is ended as one gone is.
        Err(nix::errno::Errno::ESRCH) => {
            held(&ENDED_HERE).remove(socket);
            let _ = std::fs::remove_file(socket);
            return Ok(());
        }
        Err(error) => {
            held(&ENDED_HERE).remove(socket);
            return Err(error.into());
        }
    }
    let started = Instant::now();
    while !gone(pid) && started.elapsed() < within {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if !gone(pid) {
        match nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL) {
            Ok(()) | Err(nix::errno::Errno::ESRCH) => {}
            Err(error) => return Err(error.into()),
        }
        let killed = Instant::now();
        while !gone(pid) && killed.elapsed() < gone_within {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if !gone(pid) {
            bail!(
                "its vmm (pid {pid}) was killed and is still there {} s later, held in the host's kernel: nothing of its machine is let go while it may still write, and it is tried again; the host is to be looked at",
                gone_within.as_secs()
            );
        }
    }
    let _ = std::fs::remove_file(socket);
    Ok(())
}

/// Where the vmm of `socket` writes what it says.
pub fn log_of(socket: &Path) -> PathBuf {
    socket.with_extension("log")
}

/// How many logs of vmms that ended other than as asked are kept, the
/// newest; and for how long at most.
pub const LOGS_KEPT: usize = 64;
pub const LOGS_KEPT_FOR: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// A log this young is of a vmm that may still be starting, its socket not
/// there yet: it is left as it is.
const LOG_YOUNG: Duration = STARTING;

/// Bounds the logs of vmms in `vmms` that are no longer there: a log with
/// no vmm listening beside it goes once it is older than [`LOGS_KEPT_FOR`],
/// and beyond the newest [`LOGS_KEPT`]. Those are the vmms that ended on
/// their own, were ended by the host, or whose machine faulted, or that an
/// earlier run left: a vmm ended as asked takes its log with it. Says how
/// many went.
pub fn sweep_logs(vmms: &Path, now: std::time::SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(vmms) else {
        return 0;
    };
    let mut ended: Vec<(std::time::SystemTime, PathBuf)> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .filter(|log| {
            log.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("vmm"))
        })
        .filter_map(|log| {
            let written = std::fs::metadata(&log)
                .and_then(|meta| meta.modified())
                .ok()?;
            let young = now.duration_since(written).unwrap_or_default() < LOG_YOUNG;
            (!young && !listened(&log.with_extension("sock"))).then_some((written, log))
        })
        .collect();
    ended.sort_by_key(|(written, _)| std::cmp::Reverse(*written));
    let mut gone = 0;
    for (at, (written, log)) in ended.iter().enumerate() {
        let old = now.duration_since(*written).unwrap_or_default() > LOGS_KEPT_FOR;
        if (at >= LOGS_KEPT || old) && std::fs::remove_file(log).is_ok() {
            gone += 1;
        }
    }
    if gone > 0 {
        tracing::info!(
            gone,
            kept = ended.len() - gone,
            "logs of vmms no longer here go: beyond the newest kept, or past the time they are kept"
        );
    }
    gone
}

fn ip(arguments: &[&str]) -> anyhow::Result<()> {
    let status = std::process::Command::new("ip")
        .args(arguments)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .context("ip does not run")?;
    match status.success() {
        true => Ok(()),
        false => bail!("ip {} failed: {status}", arguments.join(" ")),
    }
}

/// The name of the device of net `net` of `machine` on this worker: the
/// one it was allotted, kept with it ([`crate::taps`]).
pub fn tap_name(taps: &crate::taps::Taps, machine: &str, net: &str) -> String {
    taps.name(machine, net)
}

/// Makes the tap `name`, allotted to a net of this worker: one there is
/// that net's own, made for it before, and is only set up again; no device
/// is ever taken away to make another.
pub(crate) fn make_tap(name: &str) -> anyhow::Result<()> {
    if !Path::new("/sys/class/net").join(name).exists() {
        ip(&[
            "tuntap",
            "add",
            "dev",
            name,
            "mode",
            "tap",
            "multi_queue",
            "vnet_hdr",
        ])?;
    }
    ip(&["link", "set", name, "up"])
}

fn remove_tap(name: &str) {
    if let Err(error) = ip(&["link", "del", name]) {
        tracing::debug!("{error:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    /// A log of a vmm named `name` in `vmms`, last written `ago`.
    fn log(vmms: &Path, name: &str, ago: Duration) -> PathBuf {
        let path = vmms.join(format!("{name}.log"));
        std::fs::write(&path, b"what the vmm said").expect("a log");
        let file = std::fs::File::options()
            .write(true)
            .open(&path)
            .expect("the log");
        file.set_modified(std::time::SystemTime::now() - ago)
            .expect("its time");
        path
    }

    #[test]
    fn the_logs_of_vmms_no_longer_here_are_the_newest_64_and_none_older_than_7_days() {
        let vmms = tempfile::tempdir().expect("a directory");
        let mut ended = Vec::new();
        for minutes in 1..=70_u64 {
            ended.push(log(
                vmms.path(),
                &format!("vmm.ended-{minutes}"),
                Duration::from_secs(60 * (60 + minutes)),
            ));
        }
        let old = log(vmms.path(), "vmm.old", 8 * DAY);
        let starting = log(vmms.path(), "vmm.starting", Duration::ZERO);
        let live = log(vmms.path(), "vmm.live", 30 * DAY);
        let _listening = std::os::unix::net::UnixListener::bind(vmms.path().join("vmm.live.sock"))
            .expect("a vmm listening");
        let other = vmms.path().join("worker.log");
        std::fs::write(&other, b"not a vmm's").expect("another file");

        let gone = sweep_logs(vmms.path(), std::time::SystemTime::now());

        assert_eq!(
            gone,
            70 + 1 - LOGS_KEPT,
            "the 6 oldest ended and the one past 7 days"
        );
        assert!(
            ended[..LOGS_KEPT].iter().all(|log| log.exists()),
            "the newest 64 are kept"
        );
        assert!(
            ended[LOGS_KEPT..].iter().all(|log| !log.exists()),
            "the rest go"
        );
        assert!(!old.exists(), "none older than 7 days");
        assert!(live.exists(), "a vmm listening keeps its log, however old");
        assert!(
            starting.exists(),
            "a vmm just started, its socket not there yet, keeps its log"
        );
        assert!(other.exists(), "nothing but vmms' logs is looked at");
        assert_eq!(
            sweep_logs(vmms.path(), std::time::SystemTime::now()),
            0,
            "and again nothing"
        );
    }

    #[test]
    fn a_log_beside_a_socket_nothing_listens_on_is_of_a_vmm_gone() {
        let vmms = tempfile::tempdir().expect("a directory");
        let gone = log(vmms.path(), "vmm.gone", 8 * DAY);
        let socket = vmms.path().join("vmm.gone.sock");
        drop(std::os::unix::net::UnixListener::bind(&socket).expect("a socket"));
        // A process another test forks may hold the listener a moment
        // before its exec closes it.
        let started = Instant::now();
        while listened(&socket) && started.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(sweep_logs(vmms.path(), std::time::SystemTime::now()), 1);
        assert!(!gone.exists());
    }

    /// A process of its own listening on `socket`, as a vmm does, waited
    /// for on a thread of its own as the worker waits for its vmms.
    fn listening(socket: &Path) -> std::thread::JoinHandle<()> {
        let mut child = std::process::Command::new("python3")
            .args([
                "-c",
                "import socket, sys, time\ns = socket.socket(socket.AF_UNIX)\ns.bind(sys.argv[1])\ns.listen()\ntime.sleep(60)",
            ])
            .arg(socket)
            .spawn()
            .expect("a process that listens");
        let started = Instant::now();
        while !listened(socket) {
            assert!(started.elapsed() < Duration::from_secs(10), "it listens");
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::spawn(move || {
            let _ = child.wait();
        })
    }

    fn program() -> Program {
        Program {
            program: PathBuf::from("/nonexistent/virtax-vmm"),
            blocks: PathBuf::from("/nonexistent/blocks"),
            assets: None,
        }
    }

    #[tokio::test]
    async fn a_vmm_that_listens_but_cannot_be_reached_keeps_its_socket_and_its_log() {
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.full.sock");
        let kept = log(vmms.path(), "vmm.full", Duration::ZERO);
        // A listener that takes no connection, its backlog filled: a connect
        // fails, though it listens. This run of the worker did not start it.
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("a socket");
        listener.set_nonblocking(true).expect("non-blocking");
        let _held = backlog_filled(&socket);
        assert!(listened(&socket), "it still listens");
        for tries in 1..=UNREACHED_TRIES + 1 {
            let ended = program()
                .end_as_asked(&socket, Duration::from_secs(1))
                .await;
            let error = format!("{:#}", ended.expect_err("not ended: tried again later"));
            assert_eq!(
                error.contains("its pid is not known here"),
                tries >= UNREACHED_TRIES,
                "try {tries}: {error}"
            );
        }
        assert!(socket.exists(), "its socket stays");
        assert!(kept.exists(), "and so does its log");
        drop(listener);
    }

    /// Connections to `socket` held until its listener's backlog is full,
    /// so that the next connect fails at once.
    fn backlog_filled(socket: &Path) -> Vec<std::os::fd::OwnedFd> {
        use nix::sys::socket::{AddressFamily, SockFlag, SockType, UnixAddr, connect};
        let address = UnixAddr::new(socket).expect("an address");
        let mut held = Vec::new();
        loop {
            let stream = nix::sys::socket::socket(
                AddressFamily::Unix,
                SockType::Stream,
                SockFlag::SOCK_NONBLOCK | SockFlag::SOCK_CLOEXEC,
                None,
            )
            .expect("a socket");
            match connect(std::os::fd::AsRawFd::as_raw_fd(&stream), &address) {
                Ok(()) => held.push(stream),
                Err(nix::errno::Errno::EAGAIN) => return held,
                Err(error) => panic!("the backlog does not fill: {error}"),
            }
            assert!(held.len() < 10_000, "the backlog does not fill");
        }
    }

    /// A program that stands in for the vmm: it listens on the socket it is
    /// given orders on and takes no connection, as a vmm that stopped
    /// accepting does.
    fn takes_no_connection(directory: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let program = directory.join("stuck-vmm");
        std::fs::write(
            &program,
            "#!/bin/sh\nexec python3 -c 'import socket, sys, time\ns = socket.socket(socket.AF_UNIX)\ns.bind(sys.argv[1])\ns.listen(1)\ntime.sleep(60)' \"$2\"\n",
        )
        .expect("the program");
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).expect("runs");
        program
    }

    /// The log of a vmm this worker starts is read and written by its
    /// owner alone, the worker's: it carries what the vmm and its machine
    /// said.
    #[tokio::test]
    async fn the_log_of_a_vmm_this_worker_starts_is_its_owner_s_alone() {
        use std::os::unix::fs::PermissionsExt;
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.logged.sock");
        let program = Program {
            program: PathBuf::from("/bin/true"),
            blocks: PathBuf::from("/nonexistent/blocks"),
            assets: None,
        };
        program.spawn(&socket).expect("started");
        let mode = std::fs::metadata(log_of(&socket))
            .expect("its log")
            .permissions()
            .mode()
            & 0o7777;
        assert_eq!(mode, 0o600);
    }

    /// A log left at the vmm's name by one before, of any mode, is its
    /// owner's alone once this worker starts a vmm there.
    #[tokio::test]
    async fn a_log_left_where_this_worker_starts_a_vmm_is_its_owner_s_alone() {
        use std::os::unix::fs::PermissionsExt;
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.again.sock");
        std::fs::write(log_of(&socket), b"what one before said").expect("a log left");
        std::fs::set_permissions(log_of(&socket), std::fs::Permissions::from_mode(0o644))
            .expect("0644");
        let mut held = std::fs::File::open(log_of(&socket)).expect("held open");
        let program = Program {
            program: PathBuf::from("/bin/true"),
            blocks: PathBuf::from("/nonexistent/blocks"),
            assets: None,
        };
        program.spawn(&socket).expect("started");
        let mode = std::fs::metadata(log_of(&socket))
            .expect("its log")
            .permissions()
            .mode()
            & 0o7777;
        assert_eq!(mode, 0o600);
        let mut seen = Vec::new();
        std::io::Read::read_to_end(&mut held, &mut seen).expect("read");
        assert_eq!(
            seen, b"what one before said",
            "a descriptor opened on the log left sees nothing of this vmm's"
        );
    }

    #[tokio::test]
    async fn a_vmm_this_worker_started_that_takes_no_connection_is_ended_by_its_pid_keeping_its_log()
     {
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.stuck.sock");
        let program = Program {
            program: takes_no_connection(vmms.path()),
            blocks: PathBuf::from("/nonexistent/blocks"),
            assets: None,
        };
        program.spawn(&socket).expect("started");
        let started = Instant::now();
        while !listened(&socket) {
            assert!(started.elapsed() < Duration::from_secs(10), "it listens");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _held = backlog_filled(&socket);
        for tries in 1..UNREACHED_TRIES {
            let ended = program.end_as_asked(&socket, Duration::from_secs(1)).await;
            assert!(ended.is_err(), "try {tries}: tried again later");
            assert!(socket.exists());
        }
        program
            .end_as_asked(&socket, Duration::from_secs(1))
            .await
            .expect("ended at its last try, by its pid");
        assert!(!socket.exists(), "its socket goes");
        assert!(
            log_of(&socket).exists(),
            "a vmm that took no connection keeps its log: a fault"
        );
        let started = Instant::now();
        while held(&SPAWNED).contains_key(&socket) {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "its process is gone"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            program.signalled(&socket),
            None,
            "the signal that ended it is the worker's own"
        );
    }

    /// A process that ignores SIGTERM and is waited for only `lingers` after
    /// it started: as the kernel keeps a process killed until it is waited
    /// for, it stands for a vmm that outlives its SIGKILL until then.
    fn ignoring_sigterm(lingers: Duration) -> (nix::unistd::Pid, std::thread::JoinHandle<()>) {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "trap '' TERM; while :; do sleep 1; done"])
            .spawn()
            .expect("a process");
        let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).expect("a pid"));
        std::thread::sleep(Duration::from_millis(200));
        let waiter = std::thread::spawn(move || {
            std::thread::sleep(lingers);
            let _ = child.wait();
        });
        (pid, waiter)
    }

    #[tokio::test]
    async fn a_vmm_killed_is_ended_only_once_it_is_gone() {
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.lingers.sock");
        std::fs::write(&socket, b"").expect("its socket");
        let (pid, waiter) = ignoring_sigterm(Duration::from_millis(1500));
        let started = Instant::now();
        ended_by_its_pid_within(
            &socket,
            pid,
            Duration::from_millis(200),
            Duration::from_secs(5),
        )
        .await
        .expect("ended once it is gone");
        assert!(
            started.elapsed() >= Duration::from_millis(1200),
            "it waited for the process to be gone: {:?}",
            started.elapsed()
        );
        assert!(!socket.exists(), "its socket goes once it is gone");
        waiter.join().expect("waited for");

        let socket = vmms.path().join("vmm.stays.sock");
        std::fs::write(&socket, b"").expect("its socket");
        let (pid, waiter) = ignoring_sigterm(Duration::from_secs(3));
        let error = ended_by_its_pid_within(
            &socket,
            pid,
            Duration::from_millis(200),
            Duration::from_secs(1),
        )
        .await
        .expect_err("still there after its kill: not ended");
        assert!(format!("{error:#}").contains("still there"), "{error:#}");
        assert!(socket.exists(), "its socket stays while it may still write");
        waiter.join().expect("waited for");
    }

    /// A vmm gone before its end is asked, between the look that found it
    /// and the signal, is ended as one gone is: its socket goes, and nothing
    /// is kept of an end this worker never sent.
    #[tokio::test]
    async fn a_vmm_gone_before_its_end_is_asked_is_ended() {
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.gone.sock");
        std::fs::write(&socket, b"").expect("its socket");
        let mut child = std::process::Command::new("true")
            .spawn()
            .expect("a process");
        let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).expect("a pid"));
        child.wait().expect("waited for");
        assert!(gone(pid), "the process is gone");
        ended_by_its_pid_within(
            &socket,
            pid,
            Duration::from_millis(200),
            Duration::from_secs(1),
        )
        .await
        .expect("ended: it is gone");
        assert!(!socket.exists(), "its socket goes");
        assert!(
            !held(&ENDED_HERE).contains(&socket),
            "no end is kept as sent"
        );
    }

    #[tokio::test]
    async fn a_vmm_ended_as_asked_takes_its_log_with_it_and_one_gone_before_keeps_it() {
        let vmms = tempfile::tempdir().expect("a directory");
        let socket = vmms.path().join("vmm.asked.sock");
        let asked = log(vmms.path(), "vmm.asked", Duration::ZERO);
        let waited = listening(&socket);
        program()
            .end_as_asked(&socket, Duration::from_secs(5))
            .await
            .expect("ended");
        waited.join().expect("waited for");
        assert!(!asked.exists(), "ended here as asked: its log goes");
        assert!(!socket.exists());

        let socket = vmms.path().join("vmm.crashed.sock");
        let crashed = log(vmms.path(), "vmm.crashed", Duration::ZERO);
        drop(std::os::unix::net::UnixListener::bind(&socket).expect("a socket left behind"));
        program()
            .end_as_asked(&socket, Duration::from_secs(5))
            .await
            .expect("nothing to end");
        assert!(
            crashed.exists(),
            "a vmm gone before keeps its log, the evidence"
        );
        assert!(!socket.exists(), "its socket goes");

        let socket = vmms.path().join("vmm.ended.sock");
        let kept = log(vmms.path(), "vmm.ended", Duration::ZERO);
        let waited = listening(&socket);
        program()
            .end(&socket, Duration::from_secs(5))
            .await
            .expect("ended");
        waited.join().expect("waited for");
        assert!(
            kept.exists(),
            "ended otherwise (a start that failed): its log is kept"
        );
    }

    #[test]
    fn a_tap_is_named_the_same_for_the_same_net_of_the_same_machine() {
        let (vx, long) = (
            crate::taps::Taps::from("vx"),
            crate::taps::Taps::from("virtax-x"),
        );
        let one = tap_name(&vx, "m1", "eth0");
        assert_eq!(one, tap_name(&vx, "m1", "eth0"));
        assert_ne!(one, tap_name(&vx, "m2", "eth0"));
        assert_eq!(one.len(), 10);
        assert_eq!(tap_name(&long, "m1", "eth0").len(), 15);
    }
}
