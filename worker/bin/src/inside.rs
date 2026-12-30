use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, anyhow};
use prost::Message;
use tokio_stream::StreamExt;
use virtax_init_proto::init;
use virtax_machine::proto as model;
use virtax_vmm as vmm;

use crate::names::MachineId;
use crate::state::Net;
use crate::waiting;

const BEGIN: &str = "/virtax.init.Init/Begin";
const STOP: &str = "/virtax.init.Init/Stop";
const ENDED: &str = "/virtax.init.Init/Ended";
/// How long an ask of how the command ended may take: init answers with no
/// end after half a minute, so a little more than that.
pub(crate) const ENDED_PATIENCE: Duration = Duration::from_secs(40);
const PATIENCE: Duration = Duration::from_secs(120);
const STOPPING: Duration = Duration::from_secs(15);
const FIRST_PAUSE: Duration = Duration::from_millis(50);
/// How long one try of begin may take before it is taken as failed and tried
/// again: a connection to init that went dead without a word never answers.
pub(crate) const TRY: Duration = Duration::from_secs(20);
pub(crate) const MOST_ANSWER: usize = 4 * 1024 * 1024;
const LONGEST: Duration = Duration::from_secs(60);
/// The longest pause before a change init refused for now (a disk still in
/// use inside the machine) is asked again: it may be free any moment.
const REFUSED: Duration = Duration::from_secs(1);

fn run(run: &model::Run) -> init::Run {
    init::Run {
        command: run.command.clone(),
        args: run.args.clone(),
        workdir: run.workdir.clone(),
        user: run.user.clone(),
        when_it_ends: match run.when_it_ends() {
            model::WhenItEnds::Stop => init::WhenItEnds::Stop,
            model::WhenItEnds::Restart => init::WhenItEnds::Restart,
            model::WhenItEnds::RestartOnFailure => init::WhenItEnds::RestartOnFailure,
        }
        .into(),
        stop_signal: run.stop_signal.clone(),
    }
}

/// What a machine's environment names that the cluster has no longer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Gone {
    Store(String),
    Secret { store: String, name: String },
}

pub trait Secrets {
    /// The secret's value; none when it is there but cannot be opened here.
    fn secret(&self, secret: &model::SecretRef) -> Result<Option<Vec<u8>>, Gone>;

    /// Every secret of the store that can be opened here.
    fn store(&self, store: &str) -> Result<Vec<(String, Vec<u8>)>, Gone>;
}

/// What init is told to begin with, and what of it is left out because it
/// is gone.
pub struct Begin {
    pub bytes: Vec<u8>,
    pub gone: Vec<Gone>,
}

pub fn begin(
    machine: &str,
    name: &str,
    inside: &model::Inside,
    mounts: Vec<init::Mount>,
    secrets: &dyn Secrets,
) -> Begin {
    let mut gone = std::collections::BTreeSet::new();
    let mut env = std::collections::HashMap::new();
    let environment = inside.environment.as_ref();
    for store in environment
        .into_iter()
        .flat_map(|environment| &environment.env_from)
    {
        match secrets.store(store) {
            Ok(values) => env.extend(values),
            Err(lacks) => {
                gone.insert(lacks);
            }
        }
    }
    let mut value_of = |secret: &model::SecretRef| match secrets.secret(secret) {
        Ok(value) => value,
        Err(lacks) => {
            gone.insert(lacks);
            None
        }
    };
    for (key, value) in environment
        .into_iter()
        .flat_map(|environment| &environment.env)
    {
        let value = match value.env_value.as_ref() {
            Some(model::env_value::EnvValue::Value(value)) => Some(value.clone().into_bytes()),
            Some(model::env_value::EnvValue::Secret(secret)) => value_of(secret),
            None => None,
        };
        if let Some(value) = value {
            env.insert(key.clone(), value);
        }
    }
    let files = environment
        .into_iter()
        .flat_map(|environment| &environment.files)
        .filter_map(|file| {
            Some(init::File {
                path: file.path.clone(),
                bytes: value_of(file.secret.as_ref()?)?,
                mode: file.mode,
                user: file.user.clone(),
            })
        })
        .collect();
    let bytes = init::BeginRequest {
        run: inside.run.as_ref().map(run),
        env,
        files,
        mounts,
        services: inside
            .services
            .iter()
            .map(|service| init::UsesService {
                service: service.service.clone(),
                config: service.config.clone(),
            })
            .collect(),
        machine: machine.to_owned(),
        nets: Vec::new(),
        name: (!name.is_empty()).then(|| name.to_owned()),
        wake: None,
    }
    .encode_to_vec();
    Begin {
        bytes,
        gone: gone.into_iter().collect(),
    }
}

/// Why a machine whose environment names what is gone is not started, as
/// "it is not started: its environment names the secret token of the store
/// st_a, which is gone"; none when nothing it names is gone.
pub fn not_started(gone: &[Gone]) -> Option<String> {
    let named: Vec<String> = gone
        .iter()
        .map(|gone| match gone {
            Gone::Store(store) => format!("the store {store}"),
            Gone::Secret { store, name } => format!("the secret {name} of the store {store}"),
        })
        .collect();
    let (last, before) = named.split_last()?;
    let (named, verb) = match before {
        [] => (last.clone(), "is"),
        before => (format!("{} and {last}", before.join(", ")), "are"),
    };
    Some(format!(
        "it is not started: its environment names {named}, which {verb} gone"
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Nets {
    pub gateway: Ipv4Addr,
    pub largest: u16,
}

impl Nets {
    /// What init is told of `nets`: for a machine carried on from a point of
    /// another machine, each net's address at that point too (`former`, the
    /// point's nets), which its device's hardware address follows from until
    /// init sets it.
    pub fn settings(&self, nets: &[Net], former: &[Net]) -> Vec<init::NetSettings> {
        nets.iter()
            .filter_map(|net| {
                let address: Ipv4Addr = net.address.parse().ok()?;
                let former = former
                    .iter()
                    .find(|was| was.name == net.name)
                    .and_then(|was| was.address.parse::<Ipv4Addr>().ok())
                    .filter(|was| *was != address)
                    .map(|was| was.to_string())
                    .unwrap_or_default();
                Some(init::NetSettings {
                    net: net.name.0.clone(),
                    address: address.to_string(),
                    gateway: self.gateway.to_string(),
                    largest: u32::from(self.largest),
                    name_servers: vec![self.gateway.to_string()],
                    routes: net.routes.clone(),
                    former,
                })
            })
            .collect()
    }
}

pub fn told(begin: &[u8], nets: Vec<init::NetSettings>) -> anyhow::Result<init::BeginRequest> {
    let mut told =
        init::BeginRequest::decode(begin).context("what init is told is no BeginRequest")?;
    told.nets = nets;
    Ok(told)
}

/// The whole of `answer`, failing as `wrong` says once it would hold more
/// than [`MOST_ANSWER`]: no answer of init or of its root is longer.
pub(crate) async fn gathered(
    mut answer: impl tokio_stream::Stream<Item = Result<vmm::Characters, tonic::Status>> + Unpin,
    wrong: impl FnOnce() -> String,
) -> anyhow::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = answer.next().await {
        let chunk = chunk?.bytes;
        if bytes.len() + chunk.len() > MOST_ANSWER {
            anyhow::bail!("{}: it is longer than {MOST_ANSWER} bytes", wrong());
        }
        bytes.extend(chunk);
    }
    Ok(bytes)
}

async fn called(
    socket: &std::path::Path,
    method: &str,
    answer: &str,
    request: Vec<u8>,
) -> anyhow::Result<Vec<u8>> {
    let mut orders = crate::vmm::orders(socket);
    let said = tokio_stream::iter([vmm::CallRequest {
        method: method.to_owned(),
        said: Some(vmm::Characters { bytes: request }),
    }]);
    let mut req = tonic::Request::new(said);
    if virtax_program::telemetry::grpc::classify_guest_method(method)
        == virtax_program::telemetry::grpc::GuestCallKind::Traced
    {
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        let cx = tracing::Span::current().context();
        virtax_program::telemetry::propagate::inject_grpc(&cx, req.metadata_mut());
    }
    let answered = orders.call(req).await?.into_inner();
    gathered(answered, || {
        format!("init answered something that is no {answer}")
    })
    .await
}

/// Asks init how the machine's command last ended, once it has ended since
/// end `after`: the end, or none when none came within init's half minute.
pub async fn ended(socket: &std::path::Path, after: u64) -> anyhow::Result<Option<init::End>> {
    let request = init::EndedRequest { after }.encode_to_vec();
    let bytes = tokio::time::timeout(
        ENDED_PATIENCE,
        called(socket, ENDED, "EndedAnswer", request),
    )
    .await
    .context("init did not answer how the command ended in time")??;
    Ok(init::EndedAnswer::decode(bytes.as_slice())
        .context("init answered something that is no EndedAnswer")?
        .end)
}

/// Whether init does not know the question at all, as an init of a build
/// before it answers.
pub fn unknown_to_init(error: &anyhow::Error) -> bool {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tonic::Status>())
        .is_some_and(|status| status.code() == tonic::Code::Unimplemented)
}

pub(crate) async fn once(
    socket: &std::path::Path,
    begin: &[u8],
) -> anyhow::Result<init::BeginAnswer> {
    let bytes = called(socket, BEGIN, "BeginAnswer", begin.to_vec()).await?;
    init::BeginAnswer::decode(bytes.as_slice())
        .context("init answered something that is no BeginAnswer")
}

pub async fn stop(socket: &std::path::Path, grace: Duration) -> anyhow::Result<()> {
    let request = init::StopRequest {
        grace: grace.as_secs_f64(),
    }
    .encode_to_vec();
    let answered = tokio::time::timeout(
        grace + STOPPING,
        called(socket, STOP, "StopAnswer", request),
    )
    .await
    .context("init did not say it stopped in time")??;
    let answer = init::StopAnswer::decode(answered.as_slice())
        .context("init answered something that is no StopAnswer")?;
    match answer.stopped {
        true => Ok(()),
        false => Err(anyhow!("init says the machine did not stop")),
    }
}

/// Tells init what the machine is to run: its first begin, or, once it has
/// `begun`, a change of it (a disk or net that comes or goes).
pub async fn tell(machine: String, socket: PathBuf, told: init::BeginRequest, begun: bool) {
    let begin = told.encode_to_vec();
    keep_asking(
        machine,
        begun,
        || once(&socket, &begin),
        || until_resumed(&socket),
    )
    .await;
}

/// Whether init answered, refusing the change for now (FailedPrecondition:
/// a disk still in use inside the machine): its words when it did.
fn refused(error: &anyhow::Error) -> Option<&str> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tonic::Status>())
        .filter(|status| status.code() == tonic::Code::FailedPrecondition)
        .filter(|status| wrong_phase(status).is_none())
        .map(tonic::Status::message)
}

/// The vmm's refusal of a call for its machine's phase: never init's.
fn wrong_phase(status: &tonic::Status) -> Option<virtax_machine::proto::WrongPhase> {
    virtax_program::failure_detail::<virtax_machine::proto::WrongPhase>(
        status,
        "virtax.machine.WrongPhase",
    )
}

/// Whether the vmm refused a call because it holds the machine paused: init
/// is silent then, and neither its time nor its words count.
pub(crate) fn paused(error: &anyhow::Error) -> bool {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tonic::Status>())
        .and_then(wrong_phase)
        .is_some_and(|wrong| wrong.phase() == virtax_machine::proto::Phase::Paused)
}

/// How long a loop waits for a resume when the vmm's changes cannot be
/// followed (it does not answer them, or they end while it still holds the
/// machine paused): the only time a paused machine is asked again unbidden.
pub(crate) const PAUSED_AGAIN: Duration = Duration::from_secs(1);

/// Waits until the vmm at `socket` holds its machine paused no more, asking
/// nothing meanwhile: the vmm's changes say each phase as it comes, the one
/// it is in first, so the wait ends at the resume (or the stop, or the
/// vmm's end), whoever paused it. A vmm that cannot be followed is waited a
/// [`PAUSED_AGAIN`] for.
pub(crate) async fn until_resumed(socket: &std::path::Path) {
    let mut orders = crate::vmm::orders(socket);
    if let Ok(changes) = orders.changes(vmm::proto::ChangesRequest {}).await {
        let mut changes = changes.into_inner();
        while let Some(Ok(answer)) = changes.next().await {
            let paused = matches!(
                answer.holding,
                Some(vmm::proto::changes_answer::Holding::Busy(busy))
                    if busy.phase() == model::Phase::Paused
            );
            if !paused {
                return;
            }
        }
    }
    tokio::time::sleep(PAUSED_AGAIN).await;
}

/// Whether init refused the change for a disk still in use inside the
/// machine (its DiskBusy).
fn disk_busy(error: &anyhow::Error) -> bool {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tonic::Status>())
        .and_then(|status| {
            virtax_program::failure_detail::<init::DiskBusy>(status, "virtax.init.DiskBusy")
        })
        .is_some()
}

/// Asks init to begin until it has, each try bounded by [`TRY`], whether the
/// machine has just booted or was carried on from a point.
async fn keep_asking<F, Asked, R, Resumed>(machine: String, begun: bool, ask: F, resumed: R)
where
    F: Fn() -> Asked,
    Asked: std::future::Future<Output = anyhow::Result<init::BeginAnswer>>,
    R: Fn() -> Resumed,
    Resumed: std::future::Future<Output = ()>,
{
    let started = tokio::time::Instant::now();
    // How long init has been asked while its machine ran: what PATIENCE and
    // the words on the machine count, never a pause.
    let mut ran = Duration::ZERO;
    let mut since = started;
    let mut said_paused = false;
    let mut pause = FIRST_PAUSE;
    let mut warned = false;
    let mut tries: u32 = 0;
    loop {
        tries += 1;
        let tried = match tokio::time::timeout(TRY, ask()).await {
            Ok(tried) => tried,
            Err(_) => Err(anyhow!("init did not answer within {TRY:?}")),
        };
        let now = tokio::time::Instant::now();
        if matches!(&tried, Err(error) if paused(error)) {
            if !said_paused {
                said_paused = true;
                tracing::debug!(%machine, "the machine is paused: init is asked again at its resume");
            }
            pause = FIRST_PAUSE;
            resumed().await;
            since = tokio::time::Instant::now();
            continue;
        }
        ran += now.saturating_duration_since(since);
        since = now;
        let held = matches!(&tried, Err(error) if begun && refused(error).is_some());
        match tried {
            Ok(answer) => {
                tracing::info!(%machine, began = answer.began, tries, took_ms = started.elapsed().as_millis(), "init began what the machine runs");
                let id = MachineId::from(machine.as_str());
                waiting::over(&id, waiting::Source::Begin);
                match unset(&answer.unset) {
                    Some(why) => waiting::says(&id, waiting::Source::Variables, why),
                    None => waiting::over(&id, waiting::Source::Variables),
                }
                return;
            }
            Err(error) if begun && refused(&error).is_some() => {
                let said = refused(&error).unwrap_or_default();
                let id = MachineId::from(machine.as_str());
                // A disk in use inside is said already, in the worker's own
                // words (DiskInUse); any other change init refuses for now
                // is said in init's.
                match disk_busy(&error) {
                    true => waiting::over(&id, waiting::Source::Begin),
                    false => waiting::says(&id, waiting::Source::Begin, said),
                }
                match tries {
                    1 => tracing::info!(%machine, "init refuses the change for now: {said}"),
                    _ => {
                        tracing::debug!(%machine, tries, "init refuses the change for now: {said}")
                    }
                }
            }
            Err(error) if tries == 1 && !begun => {
                tracing::info!(%machine, "init did not answer the first begin; trying again: {error:#}");
            }
            Err(error) if tries == 1 => {
                tracing::info!(%machine, "init did not answer the begin of a change, or the begin after a wake or a carry; trying again: {error:#}");
            }
            Err(error) if !warned && ran < PATIENCE => {
                tracing::info!(%machine, tries, "init does not answer yet: {error:#}");
            }
            Err(error) => {
                if warned {
                    tracing::info!(%machine, tries, "init does not answer yet: {error:#}");
                } else {
                    warned = true;
                    tracing::warn!(%machine, tries, "init has not begun what the machine runs; trying again for as long as it runs: {error:#}");
                }
                waiting::says(
                    &MachineId::from(machine.as_str()),
                    waiting::Source::Begin,
                    format!(
                        "init in the machine has not begun its command after {tries} tries in {} s; the worker keeps asking: {error:#}",
                        ran.as_secs()
                    ),
                );
            }
        }
        // A change init refused for now is asked again soon: what held it
        // (a writer on a disk going away) may end any moment. Any other
        // failure waits the pause that grows.
        tokio::time::sleep(if held { pause.min(REFUSED) } else { pause }).await;
        pause = longer(pause);
    }
}

/// Why the machine waits for the variables init could not set, each of
/// which it names as `NAME: why`; none when it set them all.
fn unset(unset: &[String]) -> Option<String> {
    let said: Vec<String> = unset
        .iter()
        .map(|variable| match variable.split_once(": ") {
            Some((name, why)) => format!("variable {name} is not set: {why}"),
            None => format!("variable {variable} is not set"),
        })
        .collect();
    (!said.is_empty()).then(|| said.join("; "))
}

fn longer(pause: Duration) -> Duration {
    (pause * 2).min(LONGEST)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    /// A cluster with the store sto_a, which holds token, and sealed, whose
    /// value cannot be opened here; every other store is gone.
    struct OneSecret;

    impl Secrets for OneSecret {
        fn secret(&self, secret: &model::SecretRef) -> Result<Option<Vec<u8>>, Gone> {
            match (secret.store.as_str(), secret.name.as_str()) {
                ("sto_a", "token") => Ok(Some(b"hidden".to_vec())),
                ("sto_a", "sealed") => Ok(None),
                ("sto_a", name) => Err(Gone::Secret {
                    store: "sto_a".into(),
                    name: name.into(),
                }),
                (store, _) => Err(Gone::Store(store.into())),
            }
        }

        fn store(&self, store: &str) -> Result<Vec<(String, Vec<u8>)>, Gone> {
            match store {
                "sto_a" => Ok(vec![("token".into(), b"hidden".to_vec())]),
                store => Err(Gone::Store(store.into())),
            }
        }
    }

    fn secret_env(store: &str, name: &str) -> model::EnvValue {
        model::EnvValue {
            env_value: Some(model::env_value::EnvValue::Secret(model::SecretRef {
                store: store.into(),
                name: name.into(),
            })),
        }
    }

    #[test]
    fn what_the_environment_names_that_is_gone_is_left_out_and_named_and_what_cannot_be_opened_is_not_gone()
     {
        let inside = model::Inside {
            run: None,
            environment: Some(model::Environment {
                env: [
                    ("HIDDEN".to_owned(), secret_env("sto_a", "token")),
                    ("SEALED".to_owned(), secret_env("sto_a", "sealed")),
                    ("LOST".to_owned(), secret_env("sto_a", "lost")),
                    ("ELSEWHERE".to_owned(), secret_env("sto_gone", "any")),
                ]
                .into(),
                env_from: vec!["sto_a".into(), "sto_also_gone".into()],
                files: vec![model::SecretFile {
                    path: "/etc/key".into(),
                    secret: Some(model::SecretRef {
                        store: "sto_a".into(),
                        name: "key".into(),
                    }),
                    ..Default::default()
                }],
            }),
            services: Vec::new(),
        };
        let begun = begin("mch_a", "", &inside, Vec::new(), &OneSecret);
        let told = init::BeginRequest::decode(begun.bytes.as_slice()).expect("a begin request");
        let mut set: Vec<&str> = told.env.keys().map(String::as_str).collect();
        set.sort_unstable();
        assert_eq!(
            set,
            ["HIDDEN", "token"],
            "what is gone or sealed is left out"
        );
        assert!(told.files.is_empty());
        assert_eq!(
            not_started(&begun.gone).as_deref(),
            Some(
                "it is not started: its environment names the store sto_also_gone, the store sto_gone, the secret key of the store sto_a and the secret lost of the store sto_a, which are gone"
            )
        );
        assert_eq!(
            not_started(&[Gone::Store("sto_b".into())]).as_deref(),
            Some("it is not started: its environment names the store sto_b, which is gone")
        );
        assert_eq!(not_started(&[]), None);
    }

    #[test]
    fn each_variable_init_could_not_set_is_a_reason_the_machine_waits() {
        assert_eq!(unset(&[]), None);
        assert_eq!(
            unset(&[
                "PATH=: the name holds =".to_owned(),
                "EMPTY: the name is empty".to_owned(),
            ]),
            Some(
                "variable PATH= is not set: the name holds =; variable EMPTY is not set: the name is empty"
                    .to_owned()
            )
        );
        assert_eq!(
            unset(&["ODD".to_owned()]),
            Some("variable ODD is not set".to_owned())
        );
    }

    #[test]
    fn init_is_told_what_the_machine_runs_with_each_secret_s_value() {
        let inside = model::Inside {
            run: Some(model::Run {
                command: vec!["/bin/sh".into()],
                args: vec!["-c".into(), "sleep 1".into()],
                ..Default::default()
            }),
            environment: Some(model::Environment {
                env: [
                    (
                        "PLAIN".to_owned(),
                        model::EnvValue {
                            env_value: Some(model::env_value::EnvValue::Value("yes".into())),
                        },
                    ),
                    (
                        "HIDDEN".to_owned(),
                        model::EnvValue {
                            env_value: Some(model::env_value::EnvValue::Secret(model::SecretRef {
                                store: "sto_a".into(),
                                name: "token".into(),
                            })),
                        },
                    ),
                ]
                .into(),
                ..Default::default()
            }),
            services: Vec::new(),
        };
        let mounts = vec![init::Mount {
            block: "data".into(),
            at: "/data".into(),
        }];
        let told = init::BeginRequest::decode(
            begin("mch_a", "web-1", &inside, mounts.clone(), &OneSecret)
                .bytes
                .as_slice(),
        )
        .expect("a begin request");
        assert_eq!(told.machine, "mch_a");
        assert_eq!(told.name.as_deref(), Some("web-1"));
        let unnamed = init::BeginRequest::decode(
            begin("mch_b", "", &inside, Vec::new(), &OneSecret)
                .bytes
                .as_slice(),
        )
        .expect("a begin request");
        assert_eq!(unnamed.name, None);
        assert_eq!(told.run.expect("a run").command, vec!["/bin/sh".to_owned()]);
        assert_eq!(told.env.len(), 2);
        assert_eq!(told.env.get("PLAIN").map(Vec::as_slice), Some(&b"yes"[..]));
        assert_eq!(
            told.env.get("HIDDEN").map(Vec::as_slice),
            Some(&b"hidden"[..])
        );
        assert_eq!(told.mounts, mounts);
    }

    #[test]
    fn init_is_told_the_stop_signal_the_machine_s_run_has() {
        let named = model::Run {
            args: vec!["/sbin/init".into()],
            stop_signal: Some("RTMIN+3".into()),
            ..Default::default()
        };
        assert_eq!(run(&named).stop_signal.as_deref(), Some("RTMIN+3"));
        assert_eq!(run(&model::Run::default()).stop_signal, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_begin_that_fails_and_then_hangs_is_tried_again_until_init_answers() {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counting = Arc::clone(&asked);
        let ask = move || {
            let tries = counting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                match tries {
                    0 => Err(anyhow!("h2 protocol error: http2 error")),
                    1 => std::future::pending().await,
                    _ => Ok(init::BeginAnswer {
                        began: "mch_carried".into(),
                        unset: Vec::new(),
                    }),
                }
            }
        };
        let started = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(3600),
            keep_asking("mch_carried".into(), false, ask, never_paused),
        )
        .await
        .expect("init is asked again after a try that hangs, and begins");
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert!(
            started.elapsed() >= TRY,
            "the hanging try was given up after its bound"
        );
        assert!(started.elapsed() < TRY + Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_machine_whose_init_never_begins_says_why_it_waits_and_stops_saying_once_it_has() {
        let id = MachineId::from("mch_silent");
        let answering = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let answers = Arc::clone(&answering);
        let ask = move || {
            let answers = answers.load(std::sync::atomic::Ordering::SeqCst);
            async move {
                match answers {
                    true => Ok(init::BeginAnswer {
                        began: "mch_silent".into(),
                        unset: Vec::new(),
                    }),
                    false => std::future::pending().await,
                }
            }
        };
        let asking = tokio::spawn(keep_asking("mch_silent".into(), false, ask, never_paused));
        tokio::time::sleep(PATIENCE + TRY * 2).await;
        let said =
            waiting::reason(&id, waiting::Source::Begin).expect("the machine says why it waits");
        assert!(said.contains("has not begun"), "{said}");
        tokio::time::sleep((LONGEST + TRY) * 2).await;
        let later =
            waiting::reason(&id, waiting::Source::Begin).expect("the machine still says why");
        assert_ne!(later, said, "what it says keeps its tries and time current");
        answering.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(LONGEST + TRY, asking)
            .await
            .expect("it begins once init answers")
            .unwrap();
        assert_eq!(waiting::reason(&id, waiting::Source::Begin), None);
    }

    /// A change init refuses for now (a plugged net whose device has not
    /// come, a disk still in use inside) holds the machine back in init's
    /// words, until init takes it.
    #[tokio::test(start_paused = true)]
    async fn a_change_init_refuses_for_now_says_why_the_machine_waits_until_init_takes_it() {
        let id = MachineId::from("mch_refused");
        let taking = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (takes, busied) = (Arc::clone(&taking), Arc::clone(&busy));
        let ask = move || {
            let takes = takes.load(std::sync::atomic::Ordering::SeqCst);
            let busied = busied.load(std::sync::atomic::Ordering::SeqCst);
            async move {
                match (takes, busied) {
                    (true, _) => Ok(init::BeginAnswer {
                        began: "mch_refused".into(),
                        unset: Vec::new(),
                    }),
                    (false, false) => Err(anyhow::Error::from(tonic::Status::failed_precondition(
                        "the machine has no interface for the net eth1 yet",
                    ))),
                    (false, true) => Err(anyhow::Error::from(virtax_program::failure(
                        tonic::Code::FailedPrecondition,
                        "the disk data at /data is in use inside the machine",
                        "virtax.init.DiskBusy",
                        &init::DiskBusy {
                            block: "data".into(),
                            at: "/data".into(),
                        },
                    ))),
                }
            }
        };
        let asking = tokio::spawn(keep_asking("mch_refused".into(), true, ask, never_paused));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            waiting::reason(&id, waiting::Source::Begin).as_deref(),
            Some("the machine has no interface for the net eth1 yet")
        );
        busy.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            waiting::reason(&id, waiting::Source::Begin),
            None,
            "a disk in use inside is the worker's to say, in its own words"
        );
        taking.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(5), asking)
            .await
            .expect("it begins once init takes the change")
            .unwrap();
        assert_eq!(waiting::reason(&id, waiting::Source::Begin), None);
    }

    /// A vmm that serves its changes alone: the phase `phases` says, the one
    /// it is in first, then each as it comes.
    #[derive(Clone)]
    struct Changes(tokio::sync::watch::Receiver<model::Phase>);

    impl tonic::server::NamedService for Changes {
        const NAME: &'static str = "virtax.vmm.Vmm";
    }

    struct Follow(tokio::sync::watch::Receiver<model::Phase>);

    type Followed = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<vmm::proto::ChangesAnswer, tonic::Status>>
                + Send,
        >,
    >;

    impl tonic::server::ServerStreamingService<vmm::proto::ChangesRequest> for Follow {
        type Response = vmm::proto::ChangesAnswer;
        type ResponseStream = Followed;
        type Future = std::future::Ready<Result<tonic::Response<Followed>, tonic::Status>>;

        fn call(&mut self, _: tonic::Request<vmm::proto::ChangesRequest>) -> Self::Future {
            let stream = tokio_stream::wrappers::WatchStream::new(self.0.clone()).map(|phase| {
                Ok(vmm::proto::ChangesAnswer {
                    holding: Some(vmm::proto::changes_answer::Holding::Busy(Box::new(
                        vmm::proto::Busy {
                            phase: phase.into(),
                            ..Default::default()
                        },
                    ))),
                })
            });
            std::future::ready(Ok(tonic::Response::new(Box::pin(stream) as Followed)))
        }
    }

    impl tower::Service<tonic::codegen::http::Request<tonic::body::Body>> for Changes {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
        >;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            request: tonic::codegen::http::Request<tonic::body::Body>,
        ) -> Self::Future {
            let phases = self.0.clone();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                    vmm::proto::ChangesAnswer,
                    vmm::proto::ChangesRequest,
                >::default());
                Ok(grpc.server_streaming(Follow(phases), request).await)
            })
        }
    }

    /// Issue 2446: a loop waiting out a pause asks the vmm nothing: it follows
    /// the vmm's changes, and its wait ends at the resume, sooner than the
    /// second a vmm that cannot be followed is waited.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_wait_for_the_resume_follows_the_vmm_and_ends_at_it() {
        let place = tempfile::tempdir().expect("a directory");
        let socket = place.path().join("vmm.sock");
        let phases = tokio::sync::watch::Sender::new(model::Phase::Paused);
        let stop = tokio_util::sync::CancellationToken::new();
        let router = tonic::transport::Server::builder().add_service(Changes(phases.subscribe()));
        let serving = socket.clone();
        let served = stop.clone();
        tokio::spawn(async move { virtax_program::serve_unix(router, &serving, served).await });
        while !socket.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let waiting = tokio::spawn({
            let socket = socket.clone();
            async move { until_resumed(&socket).await }
        });
        tokio::time::sleep(PAUSED_AGAIN * 2).await;
        assert!(
            !waiting.is_finished(),
            "nothing ends the wait while the vmm holds it paused"
        );
        phases.send_replace(model::Phase::Running);
        tokio::time::timeout(Duration::from_millis(200), waiting)
            .await
            .expect("the wait ends at the resume, not a second after")
            .unwrap();
        stop.cancel();
        let gone = std::time::Instant::now();
        until_resumed(&place.path().join("none.sock")).await;
        assert!(
            gone.elapsed() >= PAUSED_AGAIN,
            "a vmm that cannot be followed is waited a second for"
        );
    }

    /// A begin of a machine the vmm never holds paused: its wait for a resume
    /// is never asked for.
    async fn never_paused() {
        std::future::pending::<()>().await;
    }

    /// Issue 2446: a machine paused while init is asked to begin is not said
    /// to wait on init for the pause, its time is not counted, it is asked
    /// nothing while paused, and init is asked at the resume.
    #[tokio::test(start_paused = true)]
    async fn a_begin_waits_out_a_pause_asking_nothing_and_is_asked_at_the_resume() {
        for begun in [false, true] {
            let machine = format!("mch_paused_{begun}");
            let id = MachineId::from(machine.as_str());
            let resumed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
            let (resumes, asks) = (Arc::clone(&resumed), Arc::clone(&asked));
            let named = machine.clone();
            let ask = move || {
                let resumed = resumes.load(std::sync::atomic::Ordering::SeqCst);
                asks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let began = named.clone();
                async move {
                    match resumed {
                        true => Ok(init::BeginAnswer {
                            began,
                            unset: Vec::new(),
                        }),
                        false => Err(anyhow::Error::from(virtax_program::failure(
                            tonic::Code::FailedPrecondition,
                            "the machine is paused",
                            "virtax.machine.WrongPhase",
                            &virtax_machine::proto::WrongPhase {
                                phase: virtax_machine::proto::Phase::Paused.into(),
                                toward: None,
                            },
                        ))),
                    }
                }
            };
            let resume = Arc::new(tokio::sync::Notify::new());
            let waits = Arc::new(std::sync::atomic::AtomicU32::new(0));
            let (resuming, waited) = (Arc::clone(&resume), Arc::clone(&waits));
            let until = move || {
                let (resuming, waited) = (Arc::clone(&resuming), Arc::clone(&waited));
                async move {
                    waited.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    resuming.notified().await;
                }
            };
            let asking = tokio::spawn(keep_asking(machine.clone(), begun, ask, until));
            tokio::time::sleep(PATIENCE * 2 + LONGEST * 2).await;
            assert_eq!(
                waiting::reason(&id, waiting::Source::Begin),
                None,
                "a paused machine is not said to wait on init (begun {begun})"
            );
            assert_eq!(
                (
                    asked.load(std::sync::atomic::Ordering::SeqCst),
                    waits.load(std::sync::atomic::Ordering::SeqCst)
                ),
                (1, 1),
                "asked once, refused as paused, then nothing asked for the whole pause"
            );
            resumed.store(true, std::sync::atomic::Ordering::SeqCst);
            resume.notify_one();
            tokio::time::timeout(Duration::from_millis(1), asking)
                .await
                .expect("asked at the resume, not a second after it")
                .unwrap();
            assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);
        }
    }

    /// The vmm's refusal of a machine's phase is not init's refusal of a
    /// change: only a paused one is taken as paused.
    #[test]
    fn the_vmms_word_for_a_phase_is_not_inits() {
        let of = |phase: virtax_machine::proto::Phase| {
            anyhow::Error::from(virtax_program::failure(
                tonic::Code::FailedPrecondition,
                "wrong phase",
                "virtax.machine.WrongPhase",
                &virtax_machine::proto::WrongPhase {
                    phase: phase.into(),
                    toward: None,
                },
            ))
        };
        assert!(paused(&of(virtax_machine::proto::Phase::Paused)));
        assert!(!paused(&of(virtax_machine::proto::Phase::Stopped)));
        assert_eq!(refused(&of(virtax_machine::proto::Phase::Paused)), None);
        let inits = anyhow::Error::from(tonic::Status::failed_precondition("no interface yet"));
        assert_eq!(refused(&inits), Some("no interface yet"));
        assert!(!paused(&inits));
    }

    #[test]
    fn begin_is_tried_again_soon_and_then_with_a_pause_that_grows_to_a_minute() {
        let pauses: Vec<u128> =
            std::iter::successors(Some(FIRST_PAUSE), |pause| Some(longer(*pause)))
                .take(13)
                .map(|pause| pause.as_millis())
                .collect();
        assert_eq!(
            pauses,
            [
                50, 100, 200, 400, 800, 1_600, 3_200, 6_400, 12_800, 25_600, 51_200, 60_000, 60_000
            ]
        );
    }

    /// Issue 2454: a net carried on from a point of another machine is told
    /// with its address there, which its device's hardware address follows
    /// from; one whose address is the same there, or that the point has not,
    /// is told none.
    #[test]
    fn a_carried_net_is_told_with_its_address_at_the_point() {
        let nets = Nets {
            gateway: Ipv4Addr::new(10, 64, 0, 1),
            largest: 1450,
        };
        let net = |name: &str, address: &str| Net {
            name: name.into(),
            address: address.into(),
            scope: None,
            routes: Vec::new(),
        };
        let now = [
            net("eth0", "10.64.0.9"),
            net("eth1", "10.64.1.2"),
            net("eth2", "10.64.2.9"),
        ];
        let point = [net("eth0", "10.64.0.3"), net("eth1", "10.64.1.2")];
        let told = nets.settings(&now, &point);
        assert_eq!(
            told.iter()
                .map(|net| (net.net.as_str(), net.former.as_str()))
                .collect::<Vec<_>>(),
            [("eth0", "10.64.0.3"), ("eth1", ""), ("eth2", "")]
        );
    }

    #[test]
    fn each_net_is_told_with_its_address_the_gateway_the_largest_packet_the_gateway_as_its_name_server_and_its_routes()
     {
        let nets = Nets {
            gateway: Ipv4Addr::new(10, 64, 0, 1),
            largest: 1450,
        };
        let shape = [
            Net {
                name: "eth0".into(),
                address: "10.64.0.3".into(),
                scope: None,
                routes: Vec::new(),
            },
            Net {
                name: "eth1".into(),
                address: "10.64.0.9".into(),
                scope: Some(10042),
                routes: vec!["10.200.0.0/16".into()],
            },
            Net {
                name: "eth2".into(),
                address: String::new(),
                scope: None,
                routes: Vec::new(),
            },
        ];
        let begin = init::BeginRequest {
            machine: "mch_a".into(),
            ..Default::default()
        }
        .encode_to_vec();
        let told = told(&begin, nets.settings(&shape, &[])).expect("a begin request");
        assert_eq!(told.machine, "mch_a");
        assert_eq!(
            told.nets,
            vec![
                init::NetSettings {
                    net: "eth0".into(),
                    address: "10.64.0.3".into(),
                    gateway: "10.64.0.1".into(),
                    largest: 1450,
                    name_servers: vec!["10.64.0.1".into()],
                    routes: Vec::new(),
                    former: String::new(),
                },
                init::NetSettings {
                    net: "eth1".into(),
                    address: "10.64.0.9".into(),
                    gateway: "10.64.0.1".into(),
                    largest: 1450,
                    name_servers: vec!["10.64.0.1".into()],
                    routes: vec!["10.200.0.0/16".into()],
                    former: String::new(),
                },
            ]
        );
    }

    /// A change init refuses for now (a disk still in use: FailedPrecondition)
    /// is asked again within a second each time, not after a pause that grows
    /// to a minute: once the disk is free it goes at once.
    #[tokio::test(start_paused = true)]
    async fn a_change_init_refuses_for_now_is_asked_again_within_a_second() {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counting = Arc::clone(&asked);
        let ask = move || {
            let tries = counting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                match tries {
                    0..12 => Err(anyhow::Error::from(tonic::Status::failed_precondition(
                        "the disk data at /data is in use inside the machine",
                    ))),
                    _ => Ok(init::BeginAnswer {
                        began: "mch_changed".into(),
                        unset: Vec::new(),
                    }),
                }
            }
        };
        let started = tokio::time::Instant::now();
        keep_asking("mch_changed".into(), true, ask, never_paused).await;
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 13);
        assert!(
            started.elapsed() < Duration::from_secs(12),
            "asked again within a second each time: {:?}",
            started.elapsed()
        );
    }

    /// A begun machine whose init does not answer at all (a dead guest, a
    /// broken vsock) is not asked every second: it backs off to a minute.
    #[tokio::test(start_paused = true)]
    async fn a_begun_machine_whose_init_never_answers_still_backs_off() {
        let asks = Arc::new(Mutex::new(Vec::new()));
        let asked = Arc::clone(&asks);
        let ask = move || {
            asked
                .lock()
                .expect("the asks")
                .push(tokio::time::Instant::now());
            async { Err(anyhow!("the connection to init is broken")) }
        };
        let asking = tokio::spawn(keep_asking("mch_dead".into(), true, ask, never_paused));
        tokio::time::sleep(Duration::from_secs(600)).await;
        asking.abort();
        let asks = asks.lock().expect("the asks");
        let last = asks[asks.len() - 1] - asks[asks.len() - 2];
        assert_eq!(last, LONGEST, "it waits a minute between tries by then");
        assert!(asks.len() < 30, "asked {} times in ten minutes", asks.len());
    }

    fn chunks(
        count: usize,
        each: usize,
    ) -> impl tokio_stream::Stream<Item = Result<vmm::Characters, tonic::Status>> + Unpin {
        tokio_stream::iter((0..count).map(move |_| {
            Ok(vmm::Characters {
                bytes: vec![1; each],
            })
        }))
    }

    #[tokio::test]
    async fn an_answer_of_init_is_gathered_up_to_the_bound_and_one_past_it_fails_in_init_s_words() {
        let whole = gathered(chunks(64, MOST_ANSWER / 64), || String::from("wrong"))
            .await
            .expect("an answer at the bound is whole");
        assert_eq!(whole.len(), MOST_ANSWER);
        let past = gathered(chunks(usize::MAX, 64 * 1024), || {
            String::from("init answered something that is no BeginAnswer")
        })
        .await
        .expect_err("an answer that never ends fails at the bound");
        assert_eq!(
            past.to_string(),
            format!(
                "init answered something that is no BeginAnswer: it is longer than {MOST_ANSWER} bytes"
            )
        );
    }
}
