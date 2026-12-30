use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};

use crate::work::durable;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use virtax_cluster::configuration::{HostService, Variable};

use super::guest::{Fetch, Says};
use super::said;

mod held;
use held::{Held, Links};

const FILES: &str = "files";
const CONFIG: &str = "config.json";
const LOG: &str = "log";
pub const WORKER_SOCKET: &str = "worker.sock";
/// The directory, the worker's own and of the service's group, that holds the
/// socket the worker answers the service on.
const HOSTED: &str = "hosted";
/// The service's own directory to keep things in, beside its files: made
/// once, never filled, replaced or gone into by the worker, removed only
/// with the service.
const DATA: &str = "data";
/// The variable in which the worker tells a host service where `DATA` is.
const DATA_VARIABLE: &str = "VIRTAX_DATA";
/// The worker's own directory, 0700 from the moment it is made, in which a
/// new image's files are unpacked (as `MAKING/files`) and given to the
/// service's user before they are renamed into place: no one else can reach
/// any of them while that goes on, whatever modes the image gives them.
const MAKING: &str = ".files.making";
/// Where the files an image change replaces are set aside, the worker's
/// name, before the new ones are renamed in and they are removed: files/
/// is always one image's whole files, or not there.
const REPLACED: &str = ".files.replaced";
/// The names a removal of the worker's moves directories it found too deep
/// up under, in the tree's top.
const REMOVING: &str = ".virtax-removing.";
const PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const WATCH: Duration = Duration::from_secs(1);
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
const STEADY: Duration = Duration::from_secs(60);
/// How long a copy that is ended has to end of itself before it is killed.
const PATIENCE: Duration = Duration::from_secs(10);
/// How often a copy found running is compared again while what the
/// configuration says of it cannot be known yet.
const RECHECK: Duration = Duration::from_secs(5);
const LONGEST_RECHECK: Duration = Duration::from_secs(60);
/// Beside the pid files: what each copy was started with, and the key that
/// stands a secret's value in for it there.
const STARTED: &str = ".started";
const KEY: &str = ".key";

/// The user a host service runs as, which owns the service's files and its
/// directory to keep things in alone.
pub trait Users: Send + Sync + 'static {
    /// The user and group of `service`, made when they are not there yet;
    /// `None` runs it as the worker's own user.
    fn user(&self, service: &str) -> anyhow::Result<Option<(u32, u32)>>;
}

/// A system user of each service's own, `virtax-<service>`.
pub struct System;

impl System {
    fn name(service: &str) -> String {
        virtax_cluster::configuration::host_service_user(service)
    }

    fn id(flag: &str, user: &str) -> anyhow::Result<u32> {
        let said = Command::new("id").args([flag, user]).output()?;
        if !said.status.success() {
            bail!("{user} has no id");
        }
        Ok(String::from_utf8(said.stdout)?.trim().parse()?)
    }
}

impl Users for System {
    fn user(&self, service: &str) -> anyhow::Result<Option<(u32, u32)>> {
        let user = Self::name(service);
        if Self::id("-u", &user).is_err() {
            let made = Command::new("useradd")
                .args([
                    "--system",
                    "--no-create-home",
                    "--user-group",
                    "--shell",
                    "/usr/sbin/nologin",
                    &user,
                ])
                .status()?;
            if !made.success() {
                bail!("the user {user} could not be made");
            }
            tracing::info!(service, user, "made the host service's user");
        }
        Ok(Some((Self::id("-u", &user)?, Self::id("-g", &user)?)))
    }
}

/// Runs every host service as the worker's own user: for tests.
#[cfg(test)]
pub struct Unchanged;

#[cfg(test)]
impl Users for Unchanged {
    fn user(&self, _: &str) -> anyhow::Result<Option<(u32, u32)>> {
        Ok(None)
    }
}

pub type SecretOf = Arc<dyn Fn(&str, &str) -> Option<Vec<u8>> + Send + Sync>;

/// Keeps every host service of the configuration running on this worker.
pub struct Hosts {
    /// This worker's name, which each host service is told in its environment
    /// (`VIRTAX_NODE`). It is no part of what a copy was started with: a
    /// worker's name never changes, and a copy started by a build before it
    /// is kept, without it, until it is started again.
    pub node: String,
    pub root: PathBuf,
    pub pids: PathBuf,
    pub fetch: Arc<dyn Fetch>,
    pub users: Arc<dyn Users>,
    pub secret: SecretOf,
    pub answering: Option<super::hosted::Answering>,
}

struct Place {
    directory: PathBuf,
    pid: PathBuf,
    record: PathBuf,
}

impl Place {
    fn files(&self) -> PathBuf {
        self.directory.join(FILES)
    }

    fn data(&self) -> PathBuf {
        self.directory.join(DATA)
    }

    fn socket(&self) -> PathBuf {
        self.directory.join(HOSTED).join(WORKER_SOCKET)
    }
}

/// The service's directory brought to what only the worker may change: the
/// directory itself, of the service's group and entered by its user alone of
/// all the host's (0750), its config, its log, its socket's directory and
/// what the worker keeps there are the worker's own; the service's user owns its
/// files and its directory to keep things in alone, the latter made once and
/// never gone into. A directory of a layout before, given whole to that user, is
/// taken back by the directory itself first, so that from then on no name
/// in it can change but by the worker, whatever that user's process does;
/// then each name the worker keeps there is taken back by the file itself,
/// or removed when it is anything else.
fn layout(place: &Place, user: Option<(u32, u32)>) -> anyhow::Result<Held> {
    let group = group_of(user);
    match fs::DirBuilder::new()
        .recursive(true)
        .mode(0o755)
        .create(&place.directory)
    {
        Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
            return Err(error)
                .with_context(|| format!("{} cannot be made", place.directory.display()));
        }
        _ => {}
    }
    let directory = Held::open(&place.directory)?;
    let (uid, gid) = held::own();
    let was = directory.found()?;
    if was.uid != uid {
        tracing::info!(
            directory = %place.directory.display(),
            "a host service's directory of a layout before is taken back by the worker: only its files stay the service's"
        );
    }
    directory.give(uid, group)?;
    directory.mode(0o750)?;
    for entry in [CONFIG, LOG, SAYS, DIGEST, DIGEST_BEFORE] {
        directory.take_back_file(entry)?;
    }
    directory.remove(WORKER_SOCKET)?;
    if directory
        .found_at(MAKING.as_ref())?
        .is_some_and(|found| !(found.is_dir() && found.uid == uid))
    {
        directory.remove(MAKING)?;
    }
    // What a removal cut short moved up here, as the directory of a service
    // dropped and listed again before it was removed whole, goes now.
    for name in directory.names()? {
        if name.to_str().is_some_and(|name| name.starts_with(REMOVING))
            && let Err(error) = directory.remove_tree(&name)
        {
            tracing::warn!(
                directory = %place.directory.display(),
                "what a removal cut short left is removed at the next start: {error:#}"
            );
        }
    }
    // A stop between the two renames of an image change leaves the files
    // before set aside and none in place, and DIGEST and SAYS still theirs:
    // they are put back before anything is fetched.
    if directory.found_at(FILES.as_ref())?.is_none()
        && directory
            .found_at(REPLACED.as_ref())?
            .is_some_and(|found| found.is_dir())
    {
        durable::rename_kept(
            &durable::Disk,
            &place.directory.join(REPLACED),
            &place.files(),
        )
        .context("the files set aside cannot be put back")?;
        tracing::info!(
            directory = %place.directory.display(),
            "a host service's files set aside by an image change cut short are put back"
        );
    }
    directory.own_directory(HOSTED, 0o750, group)?;
    let (uid, gid) = user.unwrap_or((uid, gid));
    directory.users_directory(DATA, uid, gid)?;
    Ok(directory)
}

/// The group a service's own files and socket are of: its user's, or the
/// worker's own when it runs as the worker's user.
fn group_of(user: Option<(u32, u32)>) -> u32 {
    user.map_or_else(|| held::own().1, |(_, gid)| gid)
}

enum Process {
    Child(Child),
    Found { pid: u32, started: u64 },
}

/// What a copy of a service was started with: the image's digest, its whole
/// command line, its config's digest and its variables, a secret's by its
/// reference and a keyed digest of its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Started {
    image: String,
    argv: Vec<String>,
    config: String,
    variables: BTreeMap<String, Kept>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kept {
    Text(String),
    Secret {
        store: String,
        name: String,
        value: String,
    },
}

impl Started {
    /// What of `self` differs from `now`, in words.
    fn differs(&self, now: &Self) -> Vec<&'static str> {
        if self.image != now.image {
            return vec!["image"];
        }
        [
            (self.argv != now.argv, "command line"),
            (self.config != now.config, "config"),
            (self.variables != now.variables, "variables"),
        ]
        .into_iter()
        .filter_map(|(differs, what)| differs.then_some(what))
        .collect()
    }
}

/// A copy found running, held against what the configuration says now.
enum Compared {
    Same,
    Differs(String),
    Unknown(String),
}

/// A copy that runs, and why it has not been compared yet when it has not.
struct Running {
    process: Process,
    unchecked: Option<String>,
}

impl Process {
    fn pid(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Found { pid, .. } => *pid,
        }
    }

    fn ended(&mut self) -> Option<String> {
        match self {
            Self::Child(child) => match child.try_wait() {
                Ok(Some(status)) => Some(status.to_string()),
                Ok(None) => None,
                Err(error) => Some(error.to_string()),
            },
            Self::Found { pid, started } => {
                (!alive(*pid, *started)).then(|| "it is gone".to_owned())
            }
        }
    }
}

/// When the process `pid` started, in the kernel's ticks since boot; none when
/// there is no such process.
pub(crate) fn started_at(pid: u32) -> Option<u64> {
    stat(pid).map(|stat| stat.started)
}

struct Stat {
    state: char,
    group: u32,
    started: u64,
}

fn stat(pid: u32) -> Option<Stat> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    Some(Stat {
        state: fields.first()?.chars().next()?,
        group: fields.get(2)?.parse().ok()?,
        started: fields.get(19)?.parse().ok()?,
    })
}

/// Whether the process `pid` that started at `started` still runs: not gone,
/// not another that took its number, not a zombie waiting to be reaped.
fn alive(pid: u32, started: u64) -> bool {
    stat(pid).is_some_and(|stat| stat.started == started && !matches!(stat.state, 'Z' | 'X'))
}

/// Ends a copy as a stop ends a process: its group is asked to end, given
/// PATIENCE, and killed if it is still there.
fn end(service: &str, pid: u32, started: u64) {
    let Some(stat) = stat(pid).filter(|stat| stat.started == started) else {
        return;
    };
    let Ok(raw) = i32::try_from(pid) else {
        return;
    };
    let target = nix::unistd::Pid::from_raw(raw);
    let send = |signal| {
        let _ = if stat.group == pid {
            nix::sys::signal::killpg(target, signal)
        } else {
            nix::sys::signal::kill(target, signal)
        };
    };
    send(nix::sys::signal::Signal::SIGTERM);
    let since = Instant::now();
    while alive(pid, started) && since.elapsed() < PATIENCE {
        std::thread::sleep(Duration::from_millis(50));
    }
    if alive(pid, started) {
        tracing::warn!(
            service,
            pid,
            "a host service did not end in time; it is killed"
        );
        send(nix::sys::signal::Signal::SIGKILL);
        while alive(pid, started) && since.elapsed() < PATIENCE * 2 {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    tracing::info!(service, pid, "a host service is ended");
}

impl Hosts {
    pub fn keep(self: Arc<Self>, configured: &[HostService], stop: &CancellationToken) {
        if let Err(error) = passed_through(&self.root) {
            tracing::warn!(root = %self.root.display(), "the directory of the host services cannot be made one they pass through: {error}");
        }
        let listed: BTreeSet<String> = configured
            .iter()
            .map(|service| service.name.to_string())
            .collect();
        let hosts = Arc::clone(&self);
        tokio::task::spawn_blocking(move || hosts.end_unlisted(&listed));
        for service in configured {
            let (hosts, service, stop) = (Arc::clone(&self), service.clone(), stop.clone());
            tokio::spawn(async move { hosts.run(service, stop).await });
        }
    }

    fn place(&self, service: &HostService) -> Place {
        let name = service.name.as_str();
        Place {
            directory: self.root.join(name),
            pid: self.pids.join(name),
            record: self.pids.join(STARTED).join(name),
        }
    }

    /// Ends every copy of a service the configuration no longer lists, and
    /// removes its directory and what was kept of it.
    fn end_unlisted(&self, listed: &BTreeSet<String>) {
        for directory in [self.pids.clone(), self.pids.join(STARTED)] {
            if directory.is_dir()
                && let Err(error) = private_directory(&directory)
            {
                tracing::warn!("{error:#}");
            }
        }
        let unlisted = |directory: &Path| -> Vec<(String, PathBuf)> {
            fs::read_dir(directory)
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .filter_map(|entry| {
                    let name = entry.file_name().into_string().ok()?;
                    (!name.starts_with('.') && !listed.contains(&name))
                        .then(|| (name, entry.path()))
                })
                .collect()
        };
        for (name, pidfile) in unlisted(&self.pids) {
            if let Some((pid, started)) = found(&pidfile) {
                tracing::info!(
                    service = name,
                    pid,
                    "a host service the configuration no longer lists is ended"
                );
                end(&name, pid, started);
            }
            if let Err(error) = fs::remove_file(&pidfile) {
                tracing::warn!(service = name, "its pid file cannot be removed: {error}");
            }
        }
        for (_, record) in unlisted(&self.pids.join(STARTED)) {
            let _ = fs::remove_file(record);
        }
        for (name, _) in unlisted(&self.root) {
            let removed = Held::open(&self.root).and_then(|root| root.remove_tree(name.as_ref()));
            match removed {
                Ok(()) => tracing::info!(
                    service = name,
                    "the directory of a host service the configuration no longer lists is removed"
                ),
                Err(error) => {
                    tracing::warn!(service = name, "its directory cannot be removed: {error:#}");
                }
            }
        }
    }

    /// The key that stands a secret's value in for it in what a copy was
    /// started with; made once, kept by the worker alone.
    fn key(&self) -> anyhow::Result<Vec<u8>> {
        let key = self.pids.join(KEY);
        if let Ok(kept) = fs::read(&key)
            && kept.len() == 32
        {
            return Ok(kept);
        }
        let mut fresh = vec![0_u8; 32];
        std::io::Read::read_exact(&mut fs::File::open("/dev/urandom")?, &mut fresh)?;
        let making = self.pids.join(format!(
            "{KEY}.{}.{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&making)
            .and_then(|mut file| std::io::Write::write_all(&mut file, &fresh))?;
        let linked = fs::hard_link(&making, &key);
        let _ = fs::remove_file(&making);
        match linked {
            Ok(()) => Ok(fresh),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(fs::read(&key)?),
            Err(error) => Err(error.into()),
        }
    }

    /// What `service` would be started with now, as far as it can be told
    /// without changing anything, and whether its registry answered: none of
    /// its files are fetched, its command line is left empty when its image
    /// is not the one kept, and its kept files stand in for what a registry
    /// that did not give the image would say.
    fn wanted(&self, service: &HostService, place: &Place) -> anyhow::Result<(Started, Answered)> {
        let kept = kept_digest(place).map(|(digest, _)| digest);
        let said = place.directory.join(SAYS);
        let (image, answered) = match self.fetch.resolve(service.image.as_str()) {
            Ok(digest) => (digest, Answered::Yes),
            Err(error) => {
                let answered = Answered::by(&error);
                (
                    kept.clone().filter(|_| said.is_file()).ok_or_else(|| {
                        error.context(format!("its image {} cannot be had", service.image))
                    })?,
                    answered,
                )
            }
        };
        let argv = if kept.as_deref() == Some(image.as_str()) {
            let says: Says = serde_json::from_slice(&fs::read(&said)?)?;
            command_line(service, &says, place)
        } else {
            Vec::new()
        };
        let (_, variables) = variables(service, &*self.secret, &self.key()?)?;
        Ok((
            Started {
                image,
                argv,
                config: hex(&Sha256::digest(config_text(service))),
                variables,
            },
            answered,
        ))
    }

    /// The copy found running of `service` held against what the
    /// configuration says of it now.
    fn compare(&self, service: &HostService) -> Compared {
        let place = self.place(service);
        // Files from before keep it held against its registry until they
        // can be fetched again, and then it differs.
        if kept_digest(&place).is_some_and(|(_, how)| how == FilesKept::Before) {
            return match self.fetch.resolve(service.image.as_str()) {
                Ok(_) => Compared::Differs(String::from(
                    "its files, kept by a build before and not made safe, are fetched again now that its registry answers",
                )),
                Err(_) => Compared::Unknown(FROM_BEFORE.to_owned()),
            };
        }
        let recorded: Option<Started> = fs::read(&place.record)
            .ok()
            .and_then(|text| serde_json::from_slice(&text).ok());
        let Some(recorded) = recorded else {
            return Compared::Differs("nothing says what it was started with".to_owned());
        };
        match self.wanted(service, &place) {
            // Its registry did not give its image: what it runs is not known
            // to be what its image is now, and it is held against it until then.
            Ok((now, answered)) if now == recorded => match answered.held() {
                Some(why) => Compared::Unknown(why.to_owned()),
                None => Compared::Same,
            },
            Ok((now, _)) => {
                Compared::Differs(format!("its {} changed", recorded.differs(&now).join(", ")))
            }
            Err(why) => Compared::Unknown(format!("{why:#}")),
        }
    }

    async fn run(self: Arc<Self>, service: HostService, stop: CancellationToken) {
        let name = service.name.to_string();
        let place = self.place(&service);
        let mut pause = FIRST_PAUSE;
        if let Some(answering) = &self.answering {
            // The socket's directory is the worker's own and of the service's
            // group before anything listens there.
            let laid = {
                let (hosts, service) = (Arc::clone(&self), service.clone());
                tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
                    let user = hosts.users.user(service.name.as_str())?;
                    layout(&hosts.place(&service), user).map(drop)
                })
                .await
            };
            match laid {
                Ok(Ok(())) => {
                    tokio::spawn(super::hosted::serve(
                        answering.clone(),
                        place.socket(),
                        stop.clone(),
                    ));
                }
                Ok(Err(error)) => said::host_service_waits(
                    &name,
                    &format!("its directory cannot be made: {error:#}"),
                ),
                Err(error) => tracing::error!(service = name, "{error}"),
            }
        }
        loop {
            let prepared = {
                let (hosts, service) = (Arc::clone(&self), service.clone());
                tokio::task::spawn_blocking(move || hosts.prepare(&service)).await
            };
            let running = match prepared {
                Ok(Ok(running)) => {
                    said::host_service_goes_on(&name);
                    Some(running)
                }
                Ok(Err(why)) => {
                    said::host_service_waits(&name, &format!("{why:#}"));
                    None
                }
                Err(error) => {
                    tracing::error!(service = name, "{error}");
                    None
                }
            };
            if let Some(Running {
                mut process,
                mut unchecked,
            }) = running
            {
                let since = Instant::now();
                let mut compared_at = Instant::now();
                let mut recheck = RECHECK;
                // Held against its registry on a task of its own: a registry
                // that holds the try keeps neither the end of the process nor
                // the stop from being seen.
                let mut comparing: Option<tokio::task::JoinHandle<Compared>> = None;
                let ended = loop {
                    if let Some(ended) = process.ended() {
                        break Some(ended);
                    }
                    if unchecked.is_some()
                        && comparing.is_none()
                        && compared_at.elapsed() >= recheck
                    {
                        let (hosts, service) = (Arc::clone(&self), service.clone());
                        comparing =
                            Some(tokio::task::spawn_blocking(move || hosts.compare(&service)));
                    }
                    let compared = tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(WATCH) => None,
                        compared = async {
                            match comparing.as_mut() {
                                Some(handle) => handle.await,
                                None => std::future::pending().await,
                            }
                        } => Some(compared),
                    };
                    let Some(compared) = compared else {
                        continue;
                    };
                    comparing = None;
                    compared_at = Instant::now();
                    let pid = process.pid();
                    match compared {
                        Ok(Compared::Same) => {
                            tracing::info!(
                                service = name,
                                pid,
                                "the host service found running was started as the configuration says now; it is kept"
                            );
                            unchecked = None;
                        }
                        Ok(Compared::Differs(what)) => {
                            tracing::info!(
                                service = name,
                                pid,
                                what,
                                "the host service found running differs from the configuration; it is replaced"
                            );
                            pause = FIRST_PAUSE;
                            break None;
                        }
                        Ok(Compared::Unknown(why)) => {
                            unchecked = Some(why);
                            recheck = (recheck * 2).min(LONGEST_RECHECK);
                        }
                        Err(error) => tracing::error!(service = name, "{error}"),
                    }
                };
                let Some(ended) = ended else {
                    // Replaced by `prepare`, which ends the copy by the start
                    // its pid file holds once the new one is ready to start.
                    continue;
                };
                let _ = fs::remove_file(&place.pid);
                tracing::warn!(
                    service = name,
                    pid = process.pid(),
                    ended,
                    "a host service ended; it is started again"
                );
                if since.elapsed() >= STEADY {
                    pause = FIRST_PAUSE;
                }
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    /// The files, the user, the config and the variables of `service`, and
    /// then its process: the one that still runs from before when it was
    /// started as the configuration says now, or a new one.
    fn prepare(&self, service: &HostService) -> anyhow::Result<Running> {
        let name = service.name.as_str();
        let place = self.place(service);
        let user = self.users.user(name)?;
        let group = group_of(user);
        let directory = layout(&place, user)?;
        private_directory(&self.pids)?;
        private_directory(&self.pids.join(STARTED))?;
        let mut replacing = None;
        if let Some((pid, started)) = found(&place.pid) {
            let process = Process::Found { pid, started };
            match self.compare(service) {
                Compared::Same => {
                    tracing::info!(
                        service = name,
                        pid,
                        "found the host service running as the configuration says; it is kept"
                    );
                    return Ok(Running {
                        process,
                        unchecked: None,
                    });
                }
                Compared::Unknown(why) => {
                    tracing::warn!(
                        service = name,
                        pid,
                        why,
                        "found the host service running; it is kept until it can be held against the configuration"
                    );
                    return Ok(Running {
                        process,
                        unchecked: Some(why),
                    });
                }
                Compared::Differs(what) => {
                    tracing::info!(
                        service = name,
                        pid,
                        what,
                        "found the host service running other than the configuration says; it is ended once the new one is ready"
                    );
                    replacing = Some((pid, started));
                }
            }
        }
        on_this_worker(service)?;
        let fresh = match (user, directory.found_at(FILES.as_ref())?) {
            (Some((uid, _)), Some(found)) if found.uid != uid => Fresh::Always,
            _ => Fresh::IfChanged,
        };
        let (image, says, how, answered) =
            keep_files(&place, service, &*self.fetch, &durable::Disk, user, fresh)?;
        let (variables, kept) = variables(service, &*self.secret, &self.key()?)?;
        let text = config_text(service);
        // The service reads its config, of its group; only the worker writes
        // it, and its log, which the service writes through what it is
        // handed.
        directory.write(CONFIG, text.as_bytes(), 0o640, group)?;
        let log = directory.append(LOG)?;
        let files = directory.sub(FILES)?;
        if let Some((uid, gid)) = user {
            // Files given to another user (one made again since), or left the
            // worker's by a power loss before they were given, are given now.
            if files.found()?.uid != uid {
                files.give_below(uid, gid, Links::None)?;
                files.give(uid, gid)?;
            }
        }
        let started_with = Started {
            image,
            argv: command_line(service, &says, &place),
            config: hex(&Sha256::digest(&text)),
            variables: kept,
        };
        let argv = argv(service, &says);
        let (program, _) = argv
            .split_first()
            .context("neither the configuration nor the image says what to run")?;
        let path = inside(&place.files(), program);
        let low_ports = match user {
            Some((uid, _)) => may_listen_on_low_ports(&files, program, uid)?,
            None => LowPorts::AsTheWorker,
        };
        match &low_ports {
            LowPorts::Not(why) => said::host_service_without(name, "low ports", why),
            LowPorts::Given | LowPorts::AsTheWorker => said::host_service_has(name, "low ports"),
        }
        let files = place.files();
        let mut command = Command::new(&path);
        command
            .args(&started_with.argv[1..])
            .env_clear()
            .env("PATH", PATH)
            .envs(variables)
            .env(virtax_cluster::configuration::NODE_VARIABLE, &self.node)
            .env(DATA_VARIABLE, place.data())
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .process_group(0);
        // The service is set before it is given its user, as a process that
        // has changed its user cannot write its own /proc files any more; it
        // goes into its files as that user, as one that cannot reach them is
        // not started there.
        let into =
            std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(files.as_os_str()))?;
        // What it may keep of the worker's capabilities across its change of
        // user: the one its program's file gives it, when it is given, and
        // nothing else. With no new privileges, a file can give a program no
        // capability its process does not hold already, so the low ports
        // are held from here and the program's own file makes them its
        // effective ones; nothing it starts holds them after its own exec.
        let keeps = if matches!(low_ports, LowPorts::Given) {
            1_u32 << CAP_NET_BIND_SERVICE
        } else {
            0
        };
        // SAFETY: crate::oom::set_own, prctl, setrlimit, setgroups, setgid,
        // setuid, capset, chdir and close_range are async-signal-safe and touch nothing of the
        // parent's memory; `into` is NUL-terminated and moved into the
        // closure, and the capability header and data live on the child's
        // own stack across the call.
        unsafe {
            command.pre_exec(move || {
                crate::oom::set_own(crate::oom::HOST_SERVICE);
                if let Some((uid, gid)) = user {
                    if keeps != 0 && libc::prctl(libc::PR_SET_KEEPCAPS, 1, 0, 0, 0) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::setgroups(0, std::ptr::null()) != 0
                        || libc::setgid(gid) != 0
                        || libc::setuid(uid) != 0
                    {
                        return Err(std::io::Error::last_os_error());
                    }
                    if keeps != 0 {
                        let header = CapabilityHeader {
                            version: LINUX_CAPABILITY_VERSION_3,
                            pid: 0,
                        };
                        let data = [
                            CapabilityData {
                                effective: 0,
                                permitted: keeps,
                                inheritable: 0,
                            },
                            CapabilityData {
                                effective: 0,
                                permitted: 0,
                                inheritable: 0,
                            },
                        ];
                        if libc::syscall(libc::SYS_capset, &raw const header, data.as_ptr()) != 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                    }
                }
                if libc::chdir(into.as_ptr()) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // A host service locks at most HOST_SERVICE_MEMLOCK of memory,
                // whatever the worker may lock itself; set before its user,
                // as a hard limit, so that it cannot raise it.
                let memlock = libc::rlimit {
                    rlim_cur: HOST_SERVICE_MEMLOCK,
                    rlim_max: HOST_SERVICE_MEMLOCK,
                };
                if libc::setrlimit(libc::RLIMIT_MEMLOCK, &raw const memlock) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // No descriptor of the worker's beyond the service's standard
                // input, output and error outlives the exec, whatever is
                // opened without O_CLOEXEC, now or later. Marked, not closed:
                // the standard library's pipe that carries an exec's failure
                // back is among them and must stay open until the exec.
                if libc::syscall(
                    libc::SYS_close_range,
                    3_u32,
                    u32::MAX,
                    libc::CLOSE_RANGE_CLOEXEC,
                ) != 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                // Neither the program nor anything it starts gains privileges
                // from a file: a program that runs as its owner runs as the
                // service's user, and a file's capabilities give no more
                // than the process holds.
                if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        if let Some((pid, started)) = replacing {
            end(name, pid, started);
            let _ = fs::remove_file(&place.pid);
        }
        let child = command
            .spawn()
            .with_context(|| format!("{program} could not be started"))?;
        let pid = child.id();
        crate::oom::said(
            &format!("the host service {name}"),
            pid,
            crate::oom::HOST_SERVICE,
        );
        let started = started_at(pid).context("the host service ended at once")?;
        write_private(&place.record, &serde_json::to_vec(&started_with)?)?;
        write_private(&place.pid, format!("{pid} {started}").as_bytes())?;
        tracing::info!(service = name, pid, at = %service.at, low_ports = %low_ports, "a host service runs");
        Ok(Running {
            process: Process::Child(child),
            // Run on files from before, it is held against its registry again
            // and again, and replaced once they can be fetched and made safe;
            // run on its kept files because its registry did not answer, it is
            // held against it until it does, and started again once on its
            // image if that has changed.
            unchecked: match (how, answered) {
                (FilesKept::Before, _) => Some(FROM_BEFORE.to_owned()),
                (FilesKept::Safe, answered) => answered.held().map(str::to_owned),
            },
        })
    }
}

const CAP_NET_BIND_SERVICE: u32 = 10;
/// How much memory a host service may lock: what a host without a word of
/// its own gives a process, whatever the worker's own unit lets it lock.
const HOST_SERVICE_MEMLOCK: libc::rlim_t = 8 * 1024 * 1024;

/// linux/capability.h's `_LINUX_CAPABILITY_VERSION_3`.
const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;

/// linux/capability.h's `__user_cap_header_struct`.
#[repr(C)]
struct CapabilityHeader {
    version: u32,
    pid: libc::c_int,
}

/// linux/capability.h's `__user_cap_data_struct`: one of two, the first for
/// capabilities 0 to 31.
#[repr(C)]
struct CapabilityData {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}
const VFS_CAP_REVISION_2: u32 = 0x0200_0000;
const VFS_CAP_FLAGS_EFFECTIVE: u32 = 0x0000_0001;

/// The file capability that lets a program listen on a port below 1024, and
/// gives it nothing else: `CAP_NET_BIND_SERVICE`, permitted and effective.
fn low_ports() -> Vec<u8> {
    [
        VFS_CAP_REVISION_2 | VFS_CAP_FLAGS_EFFECTIVE,
        1 << CAP_NET_BIND_SERVICE,
        0,
        0,
        0,
    ]
    .iter()
    .flat_map(|word| word.to_le_bytes())
    .collect()
}

/// Lets the service's program, which lies inside its files, listen on a port
/// below 1024, its address's own ports being the service's to serve; the
/// capability goes with the file, so it is set again after the files change
/// hands. The file is opened beneath the service's files as the kernel
/// resolves it, a link leading outside refused, and the capability is set on
/// what was opened, never by its name: only on a file the service's user
/// owns, so never on a file of the host's that a link inside the files
/// names.
fn may_listen_on_low_ports(files: &Held, program: &str, uid: u32) -> anyhow::Result<LowPorts> {
    let relative = inside(Path::new(""), program);
    let opened = files
        .open_beneath(&relative)
        .with_context(|| format!("{program} cannot be found inside the service's files"))?;
    let found = opened.found()?;
    if !found.is_file() {
        bail!("{program} is no file inside the service's files");
    }
    if found.uid != uid {
        bail!(
            "{program} is not the service's own file: it is linked from a file of another user's, and is not let listen on a low port"
        );
    }
    // Setting the capability replaces the file's own: a file with another
    // link (an image's applets are often one file under many names) keeps
    // what it has, and the service starts without the low ports.
    if found.links != 1 {
        return Ok(LowPorts::Not(format!(
            "its program {program} has {} links: it is not let listen on a port below 1024, as setting that would replace what each of them is let",
            found.links
        )));
    }
    opened
        .set_attribute(c"security.capability", &low_ports())
        .with_context(|| format!("{program} cannot be let listen on a low port"))?;
    Ok(LowPorts::Given)
}

/// Whether a service's program may listen on a port below 1024.
#[derive(Debug)]
enum LowPorts {
    Given,
    /// It runs as the worker's own user, whose rights it has.
    AsTheWorker,
    Not(String),
}

impl std::fmt::Display for LowPorts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Given => f.write_str("given"),
            Self::AsTheWorker => f.write_str("as the worker's user"),
            Self::Not(why) => write!(f, "not given: {why}"),
        }
    }
}

/// Whether the service's address is one of this worker's, so that it can
/// listen there; it is not while the worker's network is off or has not put
/// the address on the host yet.
fn on_this_worker(service: &HostService) -> anyhow::Result<()> {
    let at: std::net::IpAddr = service
        .at
        .as_str()
        .parse()
        .with_context(|| format!("its address {} is no address", service.at))?;
    match std::net::TcpListener::bind((at, 0)) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AddrNotAvailable => bail!(
            "its address {at} is not on this worker: the worker's network is off or has not put it there yet"
        ),
        Err(error) => Err(error).with_context(|| format!("its address {at} cannot be listened on")),
    }
}

/// The process named in `pidfile`, when it still runs: the same process, with
/// the start the file recorded, and not another that took its number since.
fn found(pidfile: &Path) -> Option<(u32, u64)> {
    let text = fs::read_to_string(pidfile).ok()?;
    let (pid, started) = text.trim().split_once(' ')?;
    let (pid, started): (u32, u64) = (pid.parse().ok()?, started.parse().ok()?);
    alive(pid, started).then_some((pid, started))
}

/// `directory`, made when it is not there, open to the worker's user alone
/// however it was made before.
fn private_directory(directory: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(directory)?;
    fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("{} cannot be kept private", directory.display()))
}

/// Writes `bytes` to `path` readable by the worker's user alone, replacing
/// what was there whatever its mode.
fn write_private(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let name = path.file_name().context("a file has a name")?;
    let making = path.with_file_name(format!(".{}.making", name.to_string_lossy()));
    let _ = fs::remove_file(&making);
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&making)
        .and_then(|mut file| std::io::Write::write_all(&mut file, bytes))?;
    fs::rename(&making, path)?;
    Ok(())
}

/// The image's digest, written once its files are made safe: files under a
/// digest kept otherwise (as `digest` was, by a build before) are fetched
/// again, as they may not be whole after a power loss.
const DIGEST: &str = "digest.safe";
/// The digest a build before wrote with its files, not made safe.
const DIGEST_BEFORE: &str = "digest";
const SAYS: &str = "says.json";

/// How a service's kept files were kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilesKept {
    /// Made safe: whole after a power loss.
    Safe,
    /// By a build before, not made safe: used only while they cannot be
    /// fetched again.
    Before,
}

/// The digest of the files kept at `place`, and how they were kept: none
/// when there are no files, or nothing says what they are.
fn kept_digest(place: &Place) -> Option<(String, FilesKept)> {
    if !place.files().is_dir() || !place.directory.join(SAYS).is_file() {
        return None;
    }
    match fs::read_to_string(place.directory.join(DIGEST)) {
        Ok(digest) => Some((digest, FilesKept::Safe)),
        Err(_) => fs::read_to_string(place.directory.join(DIGEST_BEFORE))
            .ok()
            .map(|digest| (digest, FilesKept::Before)),
    }
}

/// Whether a service's kept files are used again when its image has not
/// changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fresh {
    IfChanged,
    /// Files that are not the service's user's are unpacked anew, so that
    /// nothing of another user's is left in them; kept and given only while
    /// the image cannot be had.
    Always,
}

/// What is said while a service runs on files a build before kept.
const FROM_BEFORE: &str = "its files were kept by a build before and not made safe: they are used as they are, and fetched again as soon as its registry answers";

/// Why a copy run on its kept files is held against its registry: the
/// registry did not answer when it was started or found.
const UNANSWERED: &str = "its registry did not answer: it runs on its kept files, and is held against its registry until it does";

/// Why a copy run on its kept files is held against its registry: the
/// registry answered, and refused its image.
const REFUSED: &str = "its registry refused its image: it runs on its kept files, and is held against its registry until it gives it";

/// Whether a host service's registry gave its image when asked for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answered {
    Yes,
    No,
    Refused,
}

impl Answered {
    /// What a registry that did not give the image did, by the error's type:
    /// a refusal (no such image, or not one to be had) is an answer, and
    /// anything else is none.
    fn by(error: &anyhow::Error) -> Self {
        match error.downcast_ref::<virtax_images::ImageError>() {
            Some(virtax_images::ImageError::NoSuchImage { .. }) => Self::Refused,
            _ => Self::No,
        }
    }

    /// Why a copy is held against its registry, when it is.
    fn held(self) -> Option<&'static str> {
        match self {
            Self::Yes => None,
            Self::No => Some(UNANSWERED),
            Self::Refused => Some(REFUSED),
        }
    }
}

/// The service's files as its image has them, the image's digest, and how
/// the files were kept. The files are whole only once made safe: unpacked
/// aside, synced, renamed into place, and only then are what the image says
/// and its digest written, synced too. Files a build before kept, not made
/// safe, are used as they are only while the image cannot be fetched again.
fn keep_files(
    place: &Place,
    service: &HostService,
    fetch: &dyn Fetch,
    steps: &dyn durable::Steps,
    user: Option<(u32, u32)>,
    fresh: Fresh,
) -> anyhow::Result<(String, Says, FilesKept, Answered)> {
    let digest = fetch
        .resolve(service.image.as_str())
        .with_context(|| format!("its image {} cannot be had", service.image));
    let said = place.directory.join(SAYS);
    let files = place.files();
    let digest_file = place.directory.join(DIGEST);
    let kept = kept_digest(place);
    let kept_says = || -> anyhow::Result<Says> { Ok(serde_json::from_slice(&fs::read(&said)?)?) };
    let digest = match (digest, &kept) {
        (Ok(digest), Some((was, FilesKept::Safe)))
            if *was == digest && fresh == Fresh::IfChanged =>
        {
            return Ok((digest, kept_says()?, FilesKept::Safe, Answered::Yes));
        }
        (Ok(digest), _) => digest,
        (Err(error), Some((was, how))) => {
            match how {
                FilesKept::Safe => {
                    tracing::warn!(service = %service.name, "{error:#}; the files kept before are used")
                }
                FilesKept::Before => {
                    tracing::warn!(service = %service.name, "{error:#}; {FROM_BEFORE}")
                }
            }
            let answered = Answered::by(&error);
            return Ok((was.clone(), kept_says()?, *how, answered));
        }
        (Err(error), None) => return Err(error),
    };
    let aside = place.directory.join(MAKING);
    let directory = Held::open(&place.directory)?;
    directory.remove_tree(MAKING.as_ref())?;
    set_aside_what_was_replaced(&directory, service)?;
    // 0700 from the moment it is made: the umask can only take from it.
    fs::DirBuilder::new().mode(0o700).create(&aside)?;
    let making = aside.join(FILES);
    let says = match fetch
        .unpack(service.image.as_str(), &digest, &making)
        .with_context(|| format!("its image {} cannot be had", service.image))
    {
        Ok(says) => says,
        Err(error) => match &kept {
            Some((was, FilesKept::Before)) => {
                tracing::warn!(service = %service.name, "{error:#}; {FROM_BEFORE}");
                return Ok((was.clone(), kept_says()?, FilesKept::Before, Answered::No));
            }
            // An unpack's error does not tell a refusal from no answer.
            Some((was, FilesKept::Safe)) if fresh == Fresh::Always => {
                tracing::warn!(service = %service.name, "{error:#}; the files kept before are used, and given to the service's user");
                return Ok((was.clone(), kept_says()?, FilesKept::Safe, Answered::No));
            }
            _ => return Err(error),
        },
    };
    // Unpacked where only the worker can reach, the files are given to the
    // service's user there and synced, and only then renamed into place: no
    // name in the tree can change meanwhile but by the worker.
    if let Some((uid, gid)) = user {
        let made = Held::open(&making)?;
        made.give_below(uid, gid, Links::Inside)?;
        made.give(uid, gid)?;
    }
    durable::sync_tree(steps, &making)?;
    let replaced = place.directory.join(REPLACED);
    if directory.found_at(FILES.as_ref())?.is_some() {
        durable::rename_kept(steps, &files, &replaced)?;
    }
    durable::rename_kept(steps, &making, &files)?;
    if let Err(error) = directory.remove_tree(REPLACED.as_ref()) {
        tracing::warn!(service = %service.name, "the files replaced are removed at the next image change: {error:#}");
        // At once out of the name, which means only "set aside between the
        // two renames": what is left of an older image is never put back.
        directory.move_aside(REPLACED.as_ref(), REPLACED)?;
    }
    // Empty now; one left by a stop here is removed at the next unpack.
    let _ = fs::remove_dir(&aside);
    durable::replace(
        steps,
        &said,
        &serde_json::to_vec(&says)?,
        durable::Keeping::Synced,
    )
    .map_err(|error| anyhow::anyhow!("{} is not kept: {error}", said.display()))?;
    durable::replace(
        steps,
        &digest_file,
        digest.as_bytes(),
        durable::Keeping::Synced,
    )
    .map_err(|error| anyhow::anyhow!("{} is not kept: {error}", digest_file.display()))?;
    durable::remove(
        steps,
        &place.directory.join(DIGEST_BEFORE),
        durable::Keeping::Synced,
    )
    .map_err(|error| anyhow::anyhow!("the digest a build before kept is not removed: {error}"))?;
    Ok((digest, says, FilesKept::Safe, Answered::Yes))
}

fn config_text(service: &HostService) -> String {
    service
        .config
        .as_ref()
        .map_or_else(|| "null".to_owned(), ToString::to_string)
}

/// The whole command line of `service`: its own, then the worker's.
/// Removes what earlier image changes set aside and could not remove, as
/// much as can be: each `.files.replaced` and `.files.replaced.N`. What is
/// still in the way of this change's own setting aside is moved under a
/// fresh `.files.replaced.N`, so that no tree that cannot be removed ever
/// stops an image change.
fn set_aside_what_was_replaced(directory: &Held, service: &HostService) -> anyhow::Result<()> {
    for name in directory.names()? {
        let Some(text) = name.to_str() else { continue };
        if text != REPLACED && !text.starts_with(&format!("{REPLACED}.")) {
            continue;
        }
        if let Err(error) = directory.remove_tree(&name) {
            tracing::warn!(service = %service.name, "the files an image change replaced are not removed yet: {error:#}");
        }
    }
    if directory.found_at(REPLACED.as_ref())?.is_some() {
        directory.move_aside(REPLACED.as_ref(), REPLACED)?;
    }
    Ok(())
}

fn command_line(service: &HostService, says: &Says, place: &Place) -> Vec<String> {
    let mut line = argv(service, says);
    line.extend([
        format!("--listen={}", service.at),
        format!("--config={}", place.directory.join(CONFIG).display()),
        format!("--worker={}", place.socket().display()),
    ]);
    line
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

const BLOCK: usize = 64;

/// HMAC-SHA-256 of `message` under `key`.
fn keyed(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0_u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |with: u8| block.map(|byte| byte ^ with);
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(message)
        .finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

/// The service's variables as they are set, and as they are kept in what its
/// copy was started with: a secret by its reference and a keyed digest of its
/// value, never the value.
fn variables(
    service: &HostService,
    secret: &dyn Fn(&str, &str) -> Option<Vec<u8>>,
    key: &[u8],
) -> anyhow::Result<(BTreeMap<String, String>, BTreeMap<String, Kept>)> {
    let mut set = BTreeMap::new();
    let mut kept = BTreeMap::new();
    for (name, variable) in &service.variables {
        match variable {
            Variable::Text(text) => {
                set.insert(name.clone(), text.clone());
                kept.insert(name.clone(), Kept::Text(text.clone()));
            }
            Variable::Secret(reference) => {
                let (store, secret_name) = (reference.store.as_str(), reference.name.as_str());
                let value = secret(store, secret_name).with_context(|| {
                    format!("the secret {store}/{secret_name} of {name} does not exist")
                })?;
                let digest = hex(&keyed(key, &value));
                let value = String::from_utf8(value)
                    .with_context(|| format!("the secret {store}/{secret_name} is not text"))?;
                set.insert(name.clone(), value);
                kept.insert(
                    name.clone(),
                    Kept::Secret {
                        store: store.to_owned(),
                        name: secret_name.to_owned(),
                        value: digest,
                    },
                );
            }
        }
    }
    Ok((set, kept))
}

fn argv(service: &HostService, says: &Says) -> Vec<String> {
    let command = service
        .command
        .clone()
        .unwrap_or_else(|| says.command.clone());
    let args = if service.args.is_empty() && service.command.is_none() {
        says.args.clone()
    } else {
        service.args.clone()
    };
    command.into_iter().chain(args).collect()
}

/// `program` taken inside `files`, never outside it.
fn inside(files: &Path, program: &str) -> PathBuf {
    let relative: PathBuf = Path::new(program)
        .components()
        .filter(|part| matches!(part, std::path::Component::Normal(_)))
        .collect();
    files.join(relative)
}

/// Makes `root`, the directory of every host service's own, and each
/// directory above it this makes, one its services' users pass through and
/// cannot list (0711), whatever this program's umask: each user reaches its
/// own directory in it, and nothing else of the worker's. A directory above
/// it that was there already is left as it was.
fn passed_through(root: &Path) -> std::io::Result<()> {
    let mut made = Vec::new();
    let mut at = Some(root);
    while let Some(directory) = at {
        if directory.exists() {
            break;
        }
        made.push(directory.to_path_buf());
        at = directory.parent();
    }
    fs::create_dir_all(root)?;
    for directory in made.iter().map(PathBuf::as_path).chain([root]) {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o711))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
