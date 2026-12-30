use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::passed::{FailingCodec, Passed, failing, pass_on};
use bytes::{Buf, BufMut, Bytes};
use serde::Deserialize;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::BoxStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{Code, Response, Status};
use virtax_init_proto::init::guest_client::GuestClient;
use virtax_init_proto::init::{
    CallRequest, Chunk, ConfigureRequest, Hook, HookRequest, NoSuchService, ToldAnswer,
    UsesService, Why,
};

use crate::children::{Children, KILLED};
use crate::handoff;

pub const FILES: &str = "/virtax/services";
pub const SOCKETS: &str = "/run/virtax/services";

const PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const LAST_BACKOFF: Duration = Duration::from_secs(30);
const STEADY: Duration = Duration::from_secs(60);
const KNOCK: Duration = Duration::from_millis(50);
const STOP_GRACE: Duration = Duration::from_secs(5);
const HOOK_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Moment {
    BeforeCapture,
    AfterStartFromPoint,
    AfterWake,
}

impl From<Hook> for Moment {
    fn from(hook: Hook) -> Self {
        match hook {
            Hook::BeforeCapture => Self::BeforeCapture,
            Hook::AfterStartFromPoint => Self::AfterStartFromPoint,
            Hook::AfterWake => Self::AfterWake,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    command: Vec<String>,
    #[serde(default)]
    hooks: Vec<Moment>,
}

/// What a guest service is configured with: its config, and the machine it
/// runs in. A machine started from a point of another is another machine,
/// and its services are configured again, as for a config changed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Given {
    machine: String,
    config: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Order {
    Run(Given),
    Stop,
}

struct Kept {
    orders: watch::Sender<Order>,
    pid: watch::Receiver<Option<i32>>,
    configured: watch::Receiver<Option<Given>>,
    keeper: JoinHandle<bool>,
    /// True once the keeper's task has ended, however it ended: its sender
    /// is dropped with the task, a panic included.
    ended: watch::Receiver<bool>,
}

/// A keeper let go and still ending: a stop waits for it, and a keeper of
/// its name wanted again starts once it has ended ([`Kept::ended`]).
struct Leaving {
    name: String,
    keeper: JoinHandle<bool>,
    pid: watch::Receiver<Option<i32>>,
    ended: watch::Receiver<bool>,
}

/// Says the keeper's task ended when it is dropped, at its end or its
/// unwinding alike.
struct Ends(watch::Sender<bool>);

impl Drop for Ends {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

struct Places {
    files: PathBuf,
    sockets: PathBuf,
}

impl Places {
    fn manifest(&self, service: &str) -> PathBuf {
        self.files.join(format!("{service}.json"))
    }

    fn directory(&self, service: &str) -> PathBuf {
        self.files.join(service)
    }

    fn socket(&self, service: &str) -> PathBuf {
        self.sockets.join(format!("{service}.sock"))
    }

    fn read(&self, service: &str) -> io::Result<Manifest> {
        let text = match std::fs::read(self.manifest(service)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                crate::afresh::look_again(&self.files, || self.manifest(service).exists());
                std::fs::read(self.manifest(service))?
            }
            read => read?,
        };
        serde_json::from_slice(&text).map_err(io::Error::other)
    }
}

pub struct Services {
    places: Arc<Places>,
    children: Arc<Children>,
    kept: Mutex<BTreeMap<String, Kept>>,
    /// The keepers of services let go and still ending: a stop waits for
    /// them too, so that no service runs on once the machine's services are
    /// stopped (its disks are let go next). A service wanted again while one
    /// of its name is still ending starts once that one has ended, so that
    /// two never run at once on its one socket.
    leaving: Mutex<Vec<Leaving>>,
}

fn config_text(service: &UsesService) -> String {
    service.config.clone().unwrap_or_else(|| "null".to_owned())
}

impl Services {
    pub fn new(files: &Path, sockets: &Path, children: Arc<Children>) -> Self {
        Self {
            places: Arc::new(Places {
                files: files.to_path_buf(),
                sockets: sockets.to_path_buf(),
            }),
            children,
            kept: Mutex::new(BTreeMap::new()),
            leaving: Mutex::new(Vec::new()),
        }
    }

    fn kept(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Kept>> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn keep(&self, wanted: &[UsesService], machine: &str) {
        self.keep_from(wanted, machine, &BTreeMap::new());
    }

    pub fn resume(&self, handed: &[handoff::Service], machine: &str) {
        let wanted: Vec<UsesService> = handed
            .iter()
            .map(|service| UsesService {
                service: service.name.clone(),
                config: Some(service.config.clone()),
            })
            .collect();
        let running: BTreeMap<String, Running> = handed
            .iter()
            .filter_map(|service| {
                let pid = service.pid?;
                self.children.adopt(pid, service.ended);
                Some((
                    service.name.clone(),
                    Running {
                        pid,
                        configured: Some(Given {
                            machine: machine.to_owned(),
                            config: service.config.clone(),
                        }),
                    },
                ))
            })
            .collect();
        self.keep_from(&wanted, machine, &running);
    }

    fn keep_from(
        &self,
        wanted: &[UsesService],
        machine: &str,
        running: &BTreeMap<String, Running>,
    ) {
        let mut kept = self.kept();
        let gone: Vec<String> = kept
            .keys()
            .filter(|name| !wanted.iter().any(|service| &service.service == *name))
            .cloned()
            .collect();
        let mut leaving = self.leaving.lock().unwrap_or_else(PoisonError::into_inner);
        leaving.retain(|leaving| !leaving.keeper.is_finished());
        for name in gone {
            if let Some(service) = kept.remove(&name) {
                let _ = service.orders.send(Order::Stop);
                leaving.push(Leaving {
                    name,
                    keeper: service.keeper,
                    pid: service.pid,
                    ended: service.ended,
                });
            }
        }
        for service in wanted {
            let order = Order::Run(Given {
                machine: machine.to_owned(),
                config: config_text(service),
            });
            if let Some(known) = kept.get(&service.service) {
                known.orders.send_if_modified(|current| {
                    let changed = *current != order;
                    *current = order.clone();
                    changed
                });
                continue;
            }
            let (orders, ordered) = watch::channel(order);
            let (told_pid, pid) = watch::channel(None);
            let (told_configured, configured) = watch::channel(None);
            let keeper = Keeper {
                name: service.service.clone(),
                places: Arc::clone(&self.places),
                children: Arc::clone(&self.children),
                orders: ordered,
                pid: told_pid,
                configured: told_configured,
            };
            let running = running.get(&service.service).cloned();
            // The keepers of its name still ending stay in `leaving`, where a
            // stop waits for them whatever becomes of this one; this one
            // starts once each has ended.
            let ending: Vec<watch::Receiver<bool>> = leaving
                .iter()
                .filter(|leaving| leaving.name == service.service)
                .map(|leaving| leaving.ended.clone())
                .collect();
            let (ends, ended) = watch::channel(false);
            let keeper = tokio::spawn(async move {
                let _ends = Ends(ends);
                for mut before in ending {
                    let _ = before.wait_for(|ended| *ended).await;
                }
                keeper.keep(running).await
            });
            kept.insert(
                service.service.clone(),
                Kept {
                    orders,
                    pid,
                    configured,
                    keeper,
                    ended,
                },
            );
        }
        drop(leaving);
    }

    pub async fn stop(&self) -> Vec<String> {
        let keepers: Vec<(String, JoinHandle<bool>)> = {
            let mut kept = self.kept();
            let leaving =
                std::mem::take(&mut *self.leaving.lock().unwrap_or_else(PoisonError::into_inner));
            std::mem::take(&mut *kept)
                .into_iter()
                .map(|(name, service)| {
                    let _ = service.orders.send(Order::Stop);
                    (name, service.keeper)
                })
                .chain(
                    leaving
                        .into_iter()
                        .map(|leaving| (leaving.name, leaving.keeper)),
                )
                .collect()
        };
        let mut left = Vec::new();
        for (name, keeper) in keepers {
            if !keeper.await.unwrap_or(false) {
                left.push(name);
            }
        }
        left
    }

    pub fn hand_off(&self, ended: impl Fn(i32) -> Option<i32>) -> Vec<handoff::Service> {
        let leaving = self.leaving.lock().unwrap_or_else(PoisonError::into_inner);
        self.kept()
            .iter()
            .filter_map(|(name, service)| {
                let Order::Run(Given { config, .. }) = service.orders.borrow().clone() else {
                    return None;
                };
                // A service wanted again while one of its name still ends
                // is handed as that one: the next library starts it only
                // once it has ended, never beside it.
                let still = leaving
                    .iter()
                    .filter(|leaving| leaving.name == *name && !leaving.keeper.is_finished())
                    .find_map(|leaving| *leaving.pid.borrow());
                let pid = service.pid.borrow().or(still);
                Some(handoff::Service {
                    name: name.clone(),
                    config,
                    pid,
                    ended: pid.and_then(&ended),
                })
            })
            .collect()
    }

    pub async fn call(
        &self,
        said: impl tokio_stream::Stream<Item = Result<CallRequest, Status>> + Send + 'static,
    ) -> Result<Response<BoxStream<Chunk>>, Status> {
        let mut said = Box::pin(said);
        let first = said.next().await.transpose()?.ok_or_else(|| {
            Status::invalid_argument("a call names its service and method in its first message")
        })?;
        let path = method(&first.method)?;
        if !self.kept().contains_key(&first.service) {
            return Err(no_such_service(first.service));
        }
        let socket = self.places.socket(&first.service);
        // What the caller says goes on to the service until it ends where the
        // caller ended it; a stream that fails fails the call to the service.
        let (send, receive) = tokio::sync::mpsc::channel(16);
        if let Some(chunk) = first.said {
            let _ = send.send(Passed::Message(Bytes::from(chunk.bytes))).await;
        }
        let mut failed = pass_on(
            said,
            |request: CallRequest| request.said.map(|chunk| Bytes::from(chunk.bytes)),
            send,
        );
        let messages = tokio_stream::wrappers::ReceiverStream::new(receive);
        let channel = listening(&first.service, socket).await?;
        let mut client = tonic::client::Grpc::new(channel)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        client.ready().await.map_err(|error| {
            Status::unavailable(format!(
                "the guest service {} cannot be reached: {error}",
                first.service
            ))
        })?;
        let called = client
            .streaming(tonic::Request::new(messages), path, FailingCodec(Raw))
            .await;
        let (mut metadata, answers, _) = match called {
            Ok(called) => called.into_parts(),
            Err(_) if let Some(said) = failed.now() => {
                let answers: BoxStream<Chunk> = Box::pin(tokio_stream::iter([Err(said)]));
                return Ok(Response::new(answers));
            }
            Err(status) => return Err(status),
        };
        for header in OF_THE_BODY {
            metadata.remove(header);
        }
        let answers: BoxStream<Chunk> = Box::pin(failing(
            answers.map(|answer| {
                answer.map(|bytes| Chunk {
                    bytes: bytes.to_vec(),
                    ended: false,
                    cut: false,
                })
            }),
            failed,
        ));
        Ok(Response::from_parts(
            metadata,
            answers,
            tonic::Extensions::default(),
        ))
    }

    /// Tells each guest service that asks for `moment` of it. After a start
    /// from a point, each is told only once it is configured with what it
    /// is to have now, this machine's own id among it, within the same wait
    /// as the hook's.
    pub async fn told(&self, moment: Hook) -> ToldAnswer {
        let kept: Vec<(String, Order, watch::Receiver<Option<Given>>)> = self
            .kept()
            .iter()
            .map(|(name, kept)| {
                (
                    name.clone(),
                    kept.orders.borrow().clone(),
                    kept.configured.clone(),
                )
            })
            .collect();
        let mut telling = tokio::task::JoinSet::new();
        for (name, order, mut configured) in kept {
            let asked = self
                .places
                .read(&name)
                .is_ok_and(|manifest| manifest.hooks.contains(&Moment::from(moment)));
            if !asked {
                continue;
            }
            let socket = self.places.socket(&name);
            telling.spawn(async move {
                let until = tokio::time::Instant::now() + HOOK_WAIT;
                if moment == Hook::AfterStartFromPoint
                    && let Order::Run(given) = order
                {
                    let ready = tokio::time::timeout_at(
                        until,
                        configured.wait_for(|configured| configured.as_ref() == Some(&given)),
                    )
                    .await;
                    if !matches!(ready, Ok(Ok(_))) {
                        tracing::warn!(service = %name, ?moment, "a guest service was not configured in time with this machine's id, so it is not told");
                        return None;
                    }
                }
                let mut client = GuestClient::new(virtax_guest_program::unix_channel(socket));
                let told = tokio::time::timeout_at(
                    until,
                    client.hook(HookRequest {
                        moment: moment.into(),
                    }),
                )
                .await;
                match told {
                    Ok(Ok(answer)) if answer.get_ref().done => Some(name),
                    Ok(Ok(_)) => {
                        tracing::warn!(service = %name, ?moment, "a guest service could not do what a hook asks");
                        None
                    }
                    Ok(Err(status)) => {
                        tracing::warn!(service = %name, ?moment, %status, "a guest service failed a hook");
                        None
                    }
                    Err(_) => {
                        tracing::warn!(service = %name, ?moment, "a guest service did not answer a hook in time");
                        None
                    }
                }
            });
        }
        let mut answered: Vec<String> = telling.join_all().await.into_iter().flatten().collect();
        answered.sort();
        ToldAnswer { answered }
    }
}

fn no_such_service(service: String) -> Status {
    virtax_guest_program::failure(
        Code::NotFound,
        "the machine has no such guest service",
        "virtax.init.NoSuchService",
        &NoSuchService { service },
    )
}

fn method(named: &str) -> Result<PathAndQuery, Status> {
    let wrong = || {
        Status::invalid_argument(format!(
            "{named:?} is not a method: a method is /<package>.<Service>/<Operation>"
        ))
    };
    let (service, operation) = named
        .strip_prefix('/')
        .and_then(|rest| rest.split_once('/'))
        .ok_or_else(wrong)?;
    if service.is_empty() || operation.is_empty() || operation.contains(['/', '?']) {
        return Err(wrong());
    }
    PathAndQuery::try_from(named).map_err(|_| wrong())
}

#[derive(Debug, Clone)]
struct Running {
    pid: i32,
    configured: Option<Given>,
}

enum Outcome {
    Ended,
    Stopped { whole: bool },
}

struct Keeper {
    name: String,
    places: Arc<Places>,
    children: Arc<Children>,
    orders: watch::Receiver<Order>,
    pid: watch::Sender<Option<i32>>,
    /// What the running service was last configured with: none while it
    /// does not run, or runs not yet configured.
    configured: watch::Sender<Option<Given>>,
}

impl Keeper {
    async fn keep(mut self, mut running: Option<Running>) -> bool {
        let mut backoff = FIRST_BACKOFF;
        loop {
            if *self.orders.borrow() == Order::Stop {
                let Some(running) = running else {
                    return true;
                };
                let children = Arc::clone(&self.children);
                return self
                    .end(running.pid, async move { children.wait(running.pid).await })
                    .await;
            }
            let started = Instant::now();
            let current = match running.take() {
                Some(running) => Ok(running),
                None => self.start().map(|pid| Running {
                    pid,
                    configured: None,
                }),
            };
            match current {
                Ok(current) => {
                    self.pid.send_replace(Some(current.pid));
                    let outcome = self.watch(current).await;
                    self.pid.send_replace(None);
                    self.configured.send_replace(None);
                    match outcome {
                        Outcome::Stopped { whole } => return whole,
                        Outcome::Ended => {}
                    }
                }
                Err(error) => {
                    tracing::warn!(service = %self.name, %error, "cannot start a guest service");
                }
            }
            if started.elapsed() >= STEADY {
                backoff = FIRST_BACKOFF;
            }
            let stopped =
                tokio::time::timeout(backoff, self.orders.wait_for(|order| *order == Order::Stop))
                    .await;
            if matches!(stopped, Ok(Ok(_)) | Ok(Err(_))) {
                return true;
            }
            backoff = (backoff * 2).min(LAST_BACKOFF);
        }
    }

    fn start(&self) -> io::Result<i32> {
        if !named_well(&self.name) {
            return Err(io::Error::other(format!(
                "{:?} cannot be a guest service's name",
                self.name
            )));
        }
        let manifest = self.places.read(&self.name)?;
        let directory = self.places.directory(&self.name);
        let first = manifest
            .command
            .first()
            .ok_or_else(|| io::Error::other("the guest service names no command"))?;
        let program = within(&directory, first)?;
        let socket = self.places.socket(&self.name);
        std::fs::create_dir_all(&self.places.sockets)?;
        match std::fs::remove_file(&socket) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        let mut command = std::process::Command::new(program);
        command
            .args(&manifest.command[1..])
            .arg(&socket)
            .current_dir(&directory)
            .env_clear()
            .env("PATH", PATH)
            .stdin(Stdio::null());
        let (pid, ()) = self.children.spawn(|| {
            let child = command.spawn()?;
            let pid = i32::try_from(child.id()).map_err(io::Error::other)?;
            Ok((pid, ()))
        })?;
        tracing::info!(service = %self.name, pid, "a guest service runs");
        Ok(pid)
    }

    async fn watch(&mut self, running: Running) -> Outcome {
        let pid = running.pid;
        let children = Arc::clone(&self.children);
        let mut ended = Box::pin(async move { children.wait(pid).await });
        let mut configured = running.configured;
        self.configured.send_replace(configured.clone());
        let mut why = if configured.is_some() {
            Why::ConfigChanged
        } else {
            Why::Started
        };
        loop {
            let order = self.orders.borrow_and_update().clone();
            let given = match order {
                Order::Run(given) => given,
                Order::Stop => {
                    return Outcome::Stopped {
                        whole: self.end(pid, ended).await,
                    };
                }
            };
            if configured.as_ref() != Some(&given) {
                tokio::select! {
                    status = &mut ended => {
                        tracing::warn!(service = %self.name, status, "a guest service ended");
                        return Outcome::Ended;
                    }
                    () = configure(&self.places, &self.name, &given, why) => {
                        configured = Some(given);
                        self.configured.send_replace(configured.clone());
                        why = Why::ConfigChanged;
                        continue;
                    }
                    _ = self.orders.changed() => continue,
                }
            }
            tokio::select! {
                status = &mut ended => {
                    tracing::warn!(service = %self.name, status, "a guest service ended");
                    return Outcome::Ended;
                }
                changed = self.orders.changed() => if changed.is_err() {
                    return Outcome::Stopped { whole: self.end(pid, ended).await };
                },
            }
        }
    }

    async fn end(&self, pid: i32, ended: impl Future<Output = i32>) -> bool {
        let pid = nix::unistd::Pid::from_raw(pid);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM);
        let mut ended = Box::pin(ended);
        if tokio::time::timeout(STOP_GRACE, &mut ended).await.is_err() {
            let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
            if tokio::time::timeout(KILLED, ended).await.is_err() {
                tracing::warn!(service = %self.name, %pid, "a guest service did not end within {}s of SIGKILL", KILLED.as_secs());
                return false;
            }
        }
        let _ = std::fs::remove_file(self.places.socket(&self.name));
        tracing::info!(service = %self.name, "a guest service stopped");
        true
    }
}

async fn configure(places: &Places, name: &str, given: &Given, why: Why) {
    let mut client = GuestClient::new(virtax_guest_program::unix_channel(places.socket(name)));
    loop {
        let request = ConfigureRequest {
            config: given.config.clone(),
            machine: given.machine.clone(),
            why: why.into(),
        };
        match client.configure(request).await {
            Ok(answer) if answer.get_ref().configured => {
                tracing::info!(service = %name, ?why, "a guest service is configured");
                return;
            }
            // As a config refused: given again when the config changes or
            // the service starts again, and never said to be taken.
            Ok(_) => {
                tracing::warn!(service = %name, ?why, "a guest service could not take its config");
                return;
            }
            Err(status) if status.code() == Code::Unavailable => {
                tokio::time::sleep(KNOCK).await;
            }
            Err(status) => {
                tracing::warn!(service = %name, %status, "a guest service refused its config");
                return;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Raw;

/// The headers of a guest service's answer that speak of its body, its
/// length or how it is encoded: init's own answer is another body, each
/// message wrapped anew in a Chunk, never compressed, with its own trailers,
/// so passed on they would tell the caller of a body it is not reading (Go's
/// net/http gives a short answer a content-length). What the service accepts
/// to be sent compressed is not what init accepts either.
const OF_THE_BODY: [&str; 7] = [
    "content-length",
    "transfer-encoding",
    "content-encoding",
    "grpc-encoding",
    "grpc-accept-encoding",
    "te",
    "trailer",
];

impl Codec for Raw {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Raw;
    type Decoder = Raw;

    fn encoder(&mut self) -> Raw {
        Raw
    }

    fn decoder(&mut self) -> Raw {
        Raw
    }
}

impl Encoder for Raw {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, item: Bytes, into: &mut EncodeBuf<'_>) -> Result<(), Status> {
        into.put(item);
        Ok(())
    }
}

impl Decoder for Raw {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, from: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(from.copy_to_bytes(from.remaining())))
    }
}

fn named_well(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn within(directory: &Path, program: &str) -> io::Result<PathBuf> {
    let mut path = directory.to_path_buf();
    let mut named = false;
    for part in Path::new(program).components() {
        match part {
            std::path::Component::Normal(part) => {
                path.push(part);
                named = true;
            }
            std::path::Component::RootDir | std::path::Component::CurDir => {}
            std::path::Component::ParentDir | std::path::Component::Prefix(_) => {
                return Err(io::Error::other(format!(
                    "a guest service's command {program:?} leaves its directory"
                )));
            }
        }
    }
    if !named {
        return Err(io::Error::other(format!(
            "a guest service's command {program:?} names no program"
        )));
    }
    Ok(path)
}

const LISTENING: std::time::Duration = std::time::Duration::from_secs(5);

async fn listening(service: &str, socket: PathBuf) -> Result<tonic::transport::Channel, Status> {
    let deadline = tokio::time::Instant::now() + LISTENING;
    let mut last;
    loop {
        let at = socket.clone();
        let connector = tower::service_fn(move |_: tonic::transport::Uri| {
            let at = at.clone();
            async move {
                tokio::net::UnixStream::connect(at)
                    .await
                    .map(hyper_util::rt::TokioIo::new)
            }
        });
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(
            left,
            tonic::transport::Endpoint::from_static("http://localhost")
                .connect_with_connector(connector),
        )
        .await
        {
            Ok(Ok(channel)) => return Ok(channel),
            Ok(Err(error)) => last = error.to_string(),
            Err(_) => last = String::from("it did not answer"),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Status::unavailable(format!(
                "the guest service {service} is not listening: {last}"
            )));
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_command_is_taken_inside_the_services_own_directory() {
        let directory = Path::new("/virtax/services/db");
        assert_eq!(
            within(directory, "bin/db").unwrap(),
            directory.join("bin/db")
        );
        assert_eq!(
            within(directory, "/bin/db").unwrap(),
            directory.join("bin/db")
        );
        assert_eq!(within(directory, "./db").unwrap(), directory.join("db"));
        for leaving in ["../db", "bin/../../db", "/../etc/passwd", "", "/"] {
            assert!(within(directory, leaving).is_err(), "{leaving:?}");
        }
    }

    #[test]
    fn a_service_name_is_one_plain_part() {
        for good in ["db", "web-1", "a_b", "v1.2"] {
            assert!(named_well(good), "{good}");
        }
        for bad in ["", ".", "..", "a/b", "../x", "a b"] {
            assert!(!named_well(bad), "{bad:?}");
        }
    }
    use std::os::unix::fs::PermissionsExt;

    use prost::Message;
    use tonic::Request;
    use virtax_init_proto::init::guest_server::{Guest, GuestServer};
    use virtax_init_proto::init::root_server::{Root, RootServer};
    use virtax_init_proto::init::{ConfigureAnswer, HookAnswer, WhichAnswer, WhichRequest};

    use super::*;

    /// The stand-in guest service: what it was told, and whether it can do
    /// what it is asked (one named `unable` answers each configure and each
    /// hook that it could not).
    #[derive(Clone, Default)]
    struct Fake(Arc<Mutex<Vec<String>>>, Unable);

    #[derive(Clone, Copy, Default)]
    struct Unable(bool);

    #[tonic::async_trait]
    impl Guest for Fake {
        async fn configure(
            &self,
            request: Request<ConfigureRequest>,
        ) -> Result<Response<ConfigureAnswer>, Status> {
            let request = request.into_inner();
            self.0.lock().unwrap().push(format!(
                "{} {} {}",
                request.machine,
                request.why().as_str_name(),
                request.config
            ));
            Ok(Response::new(ConfigureAnswer {
                configured: !self.1.0,
            }))
        }

        async fn hook(
            &self,
            request: Request<HookRequest>,
        ) -> Result<Response<HookAnswer>, Status> {
            let moment = request.into_inner().moment().as_str_name();
            self.0.lock().unwrap().push(moment.to_owned());
            Ok(Response::new(HookAnswer { done: !self.1.0 }))
        }
    }

    #[tonic::async_trait]
    impl Root for Fake {
        /// Answers as Go's net/http does a short answer: with a
        /// content-length, the length of its body, one gRPC frame; and with
        /// headers of how its body is encoded, and one of its own.
        async fn which(&self, _: Request<WhichRequest>) -> Result<Response<WhichAnswer>, Status> {
            let answer = WhichAnswer {
                library: self.0.lock().unwrap().join("\n"),
            };
            let length = 5 + answer.encoded_len();
            let mut answered = Response::new(answer);
            let headers = answered.metadata_mut();
            headers.insert("content-length", length.to_string().parse().unwrap());
            headers.insert("grpc-encoding", "identity".parse().unwrap());
            headers.insert("grpc-accept-encoding", "identity".parse().unwrap());
            headers.insert("content-encoding", "identity".parse().unwrap());
            headers.insert("x-fake", "its own".parse().unwrap());
            Ok(answered)
        }
    }

    #[test]
    #[ignore = "the guest service the other tests start"]
    fn a_fake_guest_service() {
        let Some(at) = std::env::args()
            .next_back()
            .filter(|at| at.ends_with(".sock"))
        else {
            return;
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let unable = Path::new(&at).file_stem() == Some(std::ffi::OsStr::new("unable"));
        runtime.block_on(async {
            let fake = Fake(Arc::default(), Unable(unable));
            let router = tonic::transport::Server::builder()
                .add_service(GuestServer::new(fake.clone()))
                .add_service(RootServer::new(fake));
            let stop = virtax_guest_program::stop_on_signals().unwrap();
            virtax_guest_program::serve_unix(router, Path::new(&at), stop)
                .await
                .unwrap();
        });
    }

    fn uses(service: &str, config: Option<&str>) -> UsesService {
        UsesService {
            service: service.to_owned(),
            config: config.map(str::to_owned),
        }
    }

    fn give(files: &Path, name: &str, hooks: &[&str]) {
        let manifest = serde_json::json!({
            "command": [
                "bin/fake",
                "--exact",
                "services::tests::a_fake_guest_service",
                "--ignored",
                "--quiet",
            ],
            "hooks": hooks,
        });
        std::fs::create_dir_all(files.join(name).join("bin")).unwrap();
        let program = files.join(name).join("bin/fake");
        if !program.exists() {
            std::os::unix::fs::symlink(std::env::current_exe().unwrap(), program).unwrap();
        }
        std::fs::write(files.join(format!("{name}.json")), manifest.to_string()).unwrap();
    }

    async fn call(services: &Services, service: &str) -> Result<String, Status> {
        let said = CallRequest {
            service: service.to_owned(),
            method: "/virtax.init.Root/Which".to_owned(),
            said: Some(Chunk {
                bytes: WhichRequest {}.encode_to_vec(),
                ended: false,
                cut: false,
            }),
        };
        let mut answers = services
            .call(tokio_stream::iter([Ok(said)]))
            .await?
            .into_inner();
        let mut seen = String::new();
        while let Some(chunk) = answers.next().await {
            seen += &WhichAnswer::decode(chunk?.bytes.as_slice())
                .unwrap()
                .library;
        }
        Ok(seen)
    }

    async fn until(services: &Services, service: &str, wanted: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let seen = call(services, service).await;
            if seen.as_deref().ok() == Some(wanted) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{service} said {seen:?}, not {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// What init logs, from every thread of this test process: kept by one
    /// subscriber set once for the whole process.
    fn logged() -> Arc<Mutex<Vec<u8>>> {
        static KEPT: std::sync::OnceLock<Arc<Mutex<Vec<u8>>>> = std::sync::OnceLock::new();
        #[derive(Clone)]
        struct Into(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Into {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        Arc::clone(KEPT.get_or_init(|| {
            let kept = Arc::new(Mutex::new(Vec::new()));
            let writer = Into(Arc::clone(&kept));
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .finish();
            let _ = tracing::subscriber::set_global_default(subscriber);
            kept
        }))
    }

    /// Issue 2198: a guest service that answers that it could not do what a
    /// moment asks is not among those that answered; one that answers that
    /// it could not take its config is never said to be configured.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_guest_service_that_could_not_is_neither_answered_nor_configured() {
        let logs = logged();
        let place = tempfile::tempdir().unwrap();
        let files = place.path().join("services");
        let sockets = place.path().join("sockets");
        give(&files, "unable", &["before-capture"]);
        give(&files, "able", &["before-capture"]);
        let services = Services::new(&files, &sockets, Children::start([]));
        services.keep(
            &[
                uses("unable", Some(r#"{"a":1}"#)),
                uses("able", Some(r#"{"a":1}"#)),
            ],
            "mac-1",
        );
        until(&services, "unable", r#"mac-1 WHY_STARTED {"a":1}"#).await;
        until(&services, "able", r#"mac-1 WHY_STARTED {"a":1}"#).await;
        let told = services.told(Hook::BeforeCapture).await;
        assert_eq!(
            told.answered,
            ["able"],
            "only the service that did it answered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let logs = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
        let configured = |service: &str| {
            logs.lines().any(|line| {
                line.contains("a guest service is configured")
                    && line.contains(&format!("service={service}"))
            })
        };
        assert!(configured("able"), "{logs}");
        assert!(
            !configured("unable"),
            "said configured though it could not: {logs}"
        );
        services.keep(&[], "mac-1");
    }

    /// Issue 2352: a machine started from a point of another has its own id,
    /// and its guest services, running already in the point's memory, are
    /// configured again with it before they are told of the start from the
    /// point; the same machine again (a wake, a move) configures nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_machine_from_a_point_configures_its_services_with_its_own_id_before_the_hook() {
        let place = tempfile::tempdir().unwrap();
        let files = place.path().join("services");
        let sockets = place.path().join("sockets");
        give(&files, "fake", &["after-start-from-point"]);
        let services = Services::new(&files, &sockets, Children::start([]));
        services.keep(&[uses("fake", Some(r#"{"a":1}"#))], "mac-1");
        until(&services, "fake", r#"mac-1 WHY_STARTED {"a":1}"#).await;

        services.keep(&[uses("fake", Some(r#"{"a":1}"#))], "mac-2");
        let told = services.told(Hook::AfterStartFromPoint).await;
        assert_eq!(told.answered, ["fake"]);
        assert_eq!(
            call(&services, "fake").await.unwrap(),
            "mac-1 WHY_STARTED {\"a\":1}\nmac-2 WHY_CONFIG_CHANGED {\"a\":1}\nHOOK_AFTER_START_FROM_POINT",
            "configured with its own id, then told"
        );

        services.keep(&[uses("fake", Some(r#"{"a":1}"#))], "mac-2");
        services.keep(&[uses("fake", Some(r#"{"a":2}"#))], "mac-2");
        until(
            &services,
            "fake",
            "mac-1 WHY_STARTED {\"a\":1}\nmac-2 WHY_CONFIG_CHANGED {\"a\":1}\nHOOK_AFTER_START_FROM_POINT\nmac-2 WHY_CONFIG_CHANGED {\"a\":2}",
        )
        .await;
        services.keep(&[], "mac-2");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn init_starts_configures_calls_tells_restarts_and_stops_its_guest_services() {
        let place = tempfile::tempdir().unwrap();
        let files = place.path().join("services");
        let sockets = place.path().join("sockets");
        give(&files, "fake", &["before-capture"]);
        give(&files, "quiet", &[]);
        std::fs::create_dir_all(files.join("mute")).unwrap();
        std::fs::write(
            files.join("mute.json"),
            serde_json::json!({ "command": ["/bin/missing"] }).to_string(),
        )
        .unwrap();
        let services = Services::new(&files, &sockets, Children::start([]));

        services.keep(
            &[uses("fake", Some(r#"{"a":1}"#)), uses("quiet", None)],
            "mac-1",
        );
        until(&services, "fake", r#"mac-1 WHY_STARTED {"a":1}"#).await;
        until(&services, "quiet", "mac-1 WHY_STARTED null").await;

        services.keep(
            &[
                uses("fake", Some(r#"{"a":2}"#)),
                uses("quiet", None),
                uses("mute", None),
            ],
            "mac-1",
        );
        until(
            &services,
            "fake",
            "mac-1 WHY_STARTED {\"a\":1}\nmac-1 WHY_CONFIG_CHANGED {\"a\":2}",
        )
        .await;

        let told = services.told(Hook::BeforeCapture).await;
        assert_eq!(told.answered, ["fake"]);
        let told = services.told(Hook::AfterWake).await;
        assert!(told.answered.is_empty());

        // The stand-in answers with a content-length and its body's
        // encodings: none of them is put on init's answer, which is another
        // body; a header of the service's own is.
        let answered = services
            .call(tokio_stream::iter([Ok(CallRequest {
                service: "fake".to_owned(),
                method: "/virtax.init.Root/Which".to_owned(),
                said: Some(Chunk {
                    bytes: WhichRequest {}.encode_to_vec(),
                    ended: false,
                    cut: false,
                }),
            })]))
            .await
            .expect("the service answers");
        let headers = answered.metadata();
        for header in OF_THE_BODY {
            assert!(
                headers.get(header).is_none(),
                "{header} is passed on: {headers:?}"
            );
        }
        assert_eq!(
            headers.get("x-fake").and_then(|value| value.to_str().ok()),
            Some("its own")
        );
        let mut answers = answered.into_inner();
        while let Some(chunk) = answers.next().await {
            chunk.expect("each message comes whole");
        }

        let missing = call(&services, "missing").await.unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);
        let detail: NoSuchService =
            virtax_guest_program::failure_detail(&missing, "virtax.init.NoSuchService").unwrap();
        assert_eq!(detail.service, "missing");

        let asked = Instant::now();
        let refused = call(&services, "mute").await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable);
        assert!(refused.message().contains("mute"), "{}", refused.message());
        assert!(
            asked.elapsed() < Duration::from_secs(8),
            "{:?}",
            asked.elapsed()
        );

        let wrong = services
            .call(tokio_stream::iter([Ok(CallRequest {
                service: "fake".to_owned(),
                method: "/virtax.init.Root/Nothing".to_owned(),
                said: Some(Chunk {
                    bytes: Vec::new(),
                    ended: false,
                    cut: false,
                }),
            })]))
            .await;
        let unimplemented = match wrong {
            Err(status) => status,
            Ok(answers) => {
                let mut answers = answers.into_inner();
                answers.next().await.unwrap().unwrap_err()
            }
        };
        assert_eq!(unimplemented.code(), Code::Unimplemented);

        let pid = services.kept()["fake"].pid.borrow().unwrap();
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        )
        .unwrap();
        until(&services, "fake", r#"mac-1 WHY_STARTED {"a":2}"#).await;
        assert_ne!(services.kept()["fake"].pid.borrow().unwrap(), pid);

        services.keep(&[uses("fake", Some(r#"{"a":2}"#))], "mac-1");
        let gone = call(&services, "quiet").await.unwrap_err();
        assert_eq!(gone.code(), Code::NotFound);

        let handed = services.hand_off(|_| None);
        assert_eq!(handed.len(), 1);
        assert_eq!(handed[0].config, r#"{"a":2}"#);

        services.stop().await;
        assert!(!sockets.join("fake.sock").exists());
        assert!(!sockets.join("quiet.sock").exists());
    }

    /// A service let go is still ending when the machine's services are
    /// stopped: the stop waits for it too, so none runs on when the disks
    /// are let go next. The service takes a second to end on SIGTERM. In a
    /// process of its own: init's children are reaped with waitpid(-1).
    #[test]
    fn a_stop_waits_for_a_service_let_go_that_is_still_ending() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "services::tests::inside_a_stop_waits_for_a_service_let_go",
                "--ignored",
                "--test-threads=1",
            ])
            .env("VIRTAX_INIT_TEST_LET_GO", "1")
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the test's own program runs");
        let mut said = String::new();
        std::io::Read::read_to_string(child.stdout.as_mut().unwrap(), &mut said).unwrap();
        let _ = child.wait();
        assert!(said.contains("test result: ok. 1 passed"), "{said}");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "run in a process of its own by a_stop_waits_for_a_service_let_go_that_is_still_ending"]
    async fn inside_a_stop_waits_for_a_service_let_go() {
        if std::env::var_os("VIRTAX_INIT_TEST_LET_GO").is_none() {
            return;
        }
        let place = tempfile::tempdir().unwrap();
        let files = place.path().join("services");
        let sockets = place.path().join("sockets");
        let program = files.join("slow").join("bin/slow");
        std::fs::create_dir_all(program.parent().unwrap()).unwrap();
        std::fs::write(
            &program,
            "#!/bin/sh\ntrap 'sleep 1; exit 0' TERM\nwhile :; do sleep 0.1; done\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            files.join("slow.json"),
            serde_json::json!({ "command": ["bin/slow"] }).to_string(),
        )
        .unwrap();
        let services = Services::new(&files, &sockets, Children::start([]));
        services.keep(&[uses("slow", None)], "mac-1");
        let mut pid = services.kept()["slow"].pid.clone();
        let pid = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let started = *pid.borrow_and_update();
                if let Some(pid) = started {
                    return pid;
                }
                pid.changed().await.unwrap();
            }
        })
        .await
        .expect("the service starts");
        tokio::time::sleep(Duration::from_millis(300)).await;
        services.keep(&[], "mac-1");
        let left = services.stop().await;
        assert!(left.is_empty(), "{left:?}");
        // SAFETY: kill with signal 0 only asks whether the process is there.
        let there = unsafe { libc::kill(pid, 0) } == 0;
        assert!(
            !there,
            "the service let go still ran when the stop was answered"
        );
    }

    /// A service let go and wanted again while it is still ending starts
    /// again only once it has ended, and is reached on its socket after:
    /// what ends never takes the socket of what runs. The service takes a
    /// second to end on SIGTERM. In a process of its own, as above.
    #[test]
    fn a_service_wanted_again_while_it_ends_starts_once_it_has_ended_and_is_reached() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "services::tests::inside_a_service_wanted_again_while_it_ends",
                "--ignored",
                "--test-threads=1",
            ])
            .env("VIRTAX_INIT_TEST_AGAIN", "1")
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the test's own program runs");
        let mut said = String::new();
        std::io::Read::read_to_string(child.stdout.as_mut().unwrap(), &mut said).unwrap();
        let _ = child.wait();
        assert!(
            said.contains("test result: ok. 1 passed") && !said.contains("FAILED"),
            "{said}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "run in a process of its own by a_service_wanted_again_while_it_ends_starts_once_it_has_ended_and_is_reached"]
    async fn inside_a_service_wanted_again_while_it_ends() {
        if std::env::var_os("VIRTAX_INIT_TEST_AGAIN").is_none() {
            return;
        }
        let place = tempfile::tempdir().unwrap();
        let files = place.path().join("services");
        let sockets = place.path().join("sockets");
        let program = files.join("slow").join("bin/slow");
        std::fs::create_dir_all(program.parent().unwrap()).unwrap();
        std::fs::write(
            &program,
            format!(
                "#!/bin/sh\n{:?} --exact services::tests::a_fake_guest_service --ignored --quiet \"$@\" >/dev/null 2>&1 &\nfake=$!\ntrap 'sleep 1; kill $fake; wait $fake; exit 0' TERM\nwait $fake\n",
                std::env::current_exe().unwrap()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            files.join("slow.json"),
            serde_json::json!({ "command": ["bin/slow"] }).to_string(),
        )
        .unwrap();
        let services = Services::new(&files, &sockets, Children::start([]));
        let started = |services: &Services| {
            let mut pid = services.kept()["slow"].pid.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(20), async {
                    loop {
                        let started = *pid.borrow_and_update();
                        if let Some(pid) = started {
                            return pid;
                        }
                        pid.changed().await.unwrap();
                    }
                })
                .await
                .expect("the service starts")
            }
        };
        services.keep(&[uses("slow", None)], "mac-1");
        let first = started(&services).await;
        until(&services, "slow", "mac-1 WHY_STARTED null").await;
        services.keep(&[], "mac-1");
        services.keep(&[uses("slow", None)], "mac-1");
        let second = started(&services).await;
        // SAFETY: kill with signal 0 only asks whether the process is there.
        let there = unsafe { libc::kill(first, 0) } == 0;
        assert!(!there, "the service ran again while it was still ending");
        assert_ne!(first, second);
        until(&services, "slow", "mac-1 WHY_STARTED null").await;
        let left = services.stop().await;
        assert!(left.is_empty(), "{left:?}");
    }

    /// A service wanted again while it ends is handed, at a library's
    /// replace, as the one still ending, so that the next library never
    /// starts it beside that one; and a stop waits for the one ending
    /// whatever becomes of the one waiting for it (here its task is cut
    /// short, as by a panic). In a process of its own, as above.
    #[test]
    fn a_service_still_ending_is_handed_on_and_waited_for_whatever_becomes_of_the_one_after_it() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "services::tests::inside_a_service_still_ending_is_handed_on_and_waited_for",
                "--ignored",
                "--test-threads=1",
            ])
            .env("VIRTAX_INIT_TEST_STILL", "1")
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the test's own program runs");
        let mut said = String::new();
        std::io::Read::read_to_string(child.stdout.as_mut().unwrap(), &mut said).unwrap();
        let _ = child.wait();
        assert!(
            said.contains("test result: ok. 1 passed") && !said.contains("FAILED"),
            "{said}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "run in a process of its own by a_service_still_ending_is_handed_on_and_waited_for_whatever_becomes_of_the_one_after_it"]
    async fn inside_a_service_still_ending_is_handed_on_and_waited_for() {
        if std::env::var_os("VIRTAX_INIT_TEST_STILL").is_none() {
            return;
        }
        let place = tempfile::tempdir().unwrap();
        let files = place.path().join("services");
        let sockets = place.path().join("sockets");
        let program = files.join("slow").join("bin/slow");
        std::fs::create_dir_all(program.parent().unwrap()).unwrap();
        std::fs::write(
            &program,
            format!(
                "#!/bin/sh\n{:?} --exact services::tests::a_fake_guest_service --ignored --quiet \"$@\" >/dev/null 2>&1 &\nfake=$!\ntrap 'sleep 1; kill $fake; wait $fake; exit 0' TERM\nwait $fake\n",
                std::env::current_exe().unwrap()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            files.join("slow.json"),
            serde_json::json!({ "command": ["bin/slow"] }).to_string(),
        )
        .unwrap();
        let services = Services::new(&files, &sockets, Children::start([]));
        services.keep(&[uses("slow", None)], "mac-1");
        let mut pid = services.kept()["slow"].pid.clone();
        let first = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let started = *pid.borrow_and_update();
                if let Some(pid) = started {
                    return pid;
                }
                pid.changed().await.unwrap();
            }
        })
        .await
        .expect("the service starts");
        until(&services, "slow", "mac-1 WHY_STARTED null").await;
        services.keep(&[], "mac-1");
        services.keep(&[uses("slow", None)], "mac-1");
        let handed = services.hand_off(|_| None);
        let slow = handed
            .iter()
            .find(|service| service.name == "slow")
            .expect("the service wanted again is handed");
        assert_eq!(slow.pid, Some(first), "handed as the one still ending");
        services.kept()["slow"].keeper.abort();
        let _ = services.stop().await;
        // SAFETY: kill with signal 0 only asks whether the process is there.
        let there = unsafe { libc::kill(first, 0) } == 0;
        assert!(
            !there,
            "the stop was answered while the one ending still ran"
        );
    }
}
