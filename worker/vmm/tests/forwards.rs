use std::time::{Duration, Instant};

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use virtax_init_proto::init;
use virtax_machine::proto as machine;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const PATIENCE: Duration = Duration::from_secs(60);
/// The machine's command: mounts of its own on /tmp and /run, which init's
/// own view does not have and every session's command does, then it keeps on.
const KEEPING: &str = "mount --make-rprivate / && mount -t tmpfs -o mode=1777 tmpfs /tmp && mount -t tmpfs -o mode=755 tmpfs /run && touch /run/the-commands-own && while true; do sleep 1; done";
/// The user a session runs as, as alpine has it.
const SESSION: &str = "nobody";
const SESSION_UID: &str = "65534";
const PROBE_USER: &str = "\u{1}virtax-probe";
const PROBE_PLACE: &str = "/proc/self/virtax-probe-nothing-listens";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

type Answers = tonic::Streaming<Characters>;

/// One call through the vmm to init: what is said to it, and its answers.
struct Talk {
    saying_on: Option<mpsc::Sender<CallRequest>>,
    calling: Option<tokio::task::JoinHandle<Result<Answers, tonic::Status>>>,
    answers: Option<Answers>,
}

impl Talk {
    /// A call whose request is all said with its first message: init answers
    /// one only once the request has ended.
    async fn once(vmm: &VmmClient<Channel>, method: &str, first: &impl Message) -> Self {
        let mut talk = Self::open(vmm, method, first).await;
        talk.saying_on = None;
        talk
    }

    async fn open(vmm: &VmmClient<Channel>, method: &str, first: &impl Message) -> Self {
        let (saying, said) = mpsc::channel(16);
        saying
            .send(CallRequest {
                method: method.to_owned(),
                said: Some(Characters {
                    bytes: first.encode_to_vec(),
                }),
            })
            .await
            .expect("the call takes its first message");
        let mut vmm = vmm.clone();
        let calling = tokio::spawn(async move {
            vmm.call(ReceiverStream::new(said))
                .await
                .map(tonic::Response::into_inner)
        });
        Self {
            saying_on: Some(saying),
            calling: Some(calling),
            answers: None,
        }
    }

    /// Whether init took the call: its answer has begun, or it refused.
    async fn opened(&mut self) -> Result<(), tonic::Status> {
        if let Some(calling) = self.calling.take() {
            self.answers = Some(calling.await.expect("the call runs")?);
        }
        Ok(())
    }

    async fn next<A: Message + Default>(&mut self) -> Result<Option<A>, tonic::Status> {
        self.opened().await?;
        let answers = self.answers.as_mut().expect("the call was made");
        Ok(answers
            .message()
            .await?
            .map(|characters| A::decode(characters.bytes.as_slice()).expect("an answer decodes")))
    }
}

/// A command run inside the machine, as `user` when given.
async fn run(vmm: &VmmClient<Channel>, user: Option<&str>, script: &str) -> Talk {
    Talk::open(
        vmm,
        "/virtax.init.Init/Exec",
        &init::ExecRequest {
            command: vec!["/bin/sh".into(), "-c".into(), script.into()],
            user: user.map(str::to_owned),
            ..Default::default()
        },
    )
    .await
}

/// All a command writes until it ends.
async fn output(mut talk: Talk) -> String {
    let mut said = String::new();
    while let Some(written) = talk
        .next::<init::Written>()
        .await
        .expect("the command runs")
    {
        match written.written {
            Some(init::written::Written::Output(bytes) | init::written::Written::Errors(bytes)) => {
                said.push_str(&String::from_utf8_lossy(&bytes));
            }
            Some(init::written::Written::Exited(_)) => break,
            _ => {}
        }
    }
    said
}

async fn shell(vmm: &VmmClient<Channel>, script: &str) -> String {
    output(run(vmm, None, script).await).await
}

/// Waits until `script` prints `wanted` inside the machine.
async fn until(vmm: &VmmClient<Channel>, script: &str, wanted: &str) {
    let started = Instant::now();
    loop {
        let said = shell(vmm, script).await;
        if said.trim() == wanted {
            return;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "`{script}` printed {said:?}, never {wanted:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn socket(path: &str) -> init::Place {
    init::Place {
        at: Some(init::place::At::Socket(path.to_owned())),
    }
}

async fn tunnelled(
    vmm: &VmmClient<Channel>,
    to: init::Place,
    user: &str,
) -> Result<Talk, tonic::Status> {
    let mut talk = Talk::open(
        vmm,
        "/virtax.init.Init/Tunnel",
        &init::TunnelRequest {
            to: Some(to),
            sent: None,
            r#as: Some(user.to_owned()),
        },
    )
    .await;
    talk.opened().await.map(|()| talk)
}

async fn listened(
    vmm: &VmmClient<Channel>,
    at: init::Place,
    user: &str,
) -> Result<Talk, tonic::Status> {
    let mut talk = Talk::once(
        vmm,
        "/virtax.init.Init/Listen",
        &init::ListenRequest {
            at: Some(at),
            r#for: None,
            r#as: Some(user.to_owned()),
        },
    )
    .await;
    talk.opened().await.map(|()| talk)
}

fn said(status: &tonic::Status) -> String {
    let named = [
        "virtax.init.NoUserSaid",
        "virtax.init.NoSuchUser",
        "virtax.init.NothingListens",
        "virtax.init.NotAllowed",
    ]
    .into_iter()
    .find(|name| virtax_program::failure_detail::<AnyDetail>(status, name).is_some());
    format!(
        "{:?}, \"{}\", detail {}",
        status.code(),
        status.message(),
        named.unwrap_or("none")
    )
}

/// A detail read for its name alone.
#[derive(Clone, PartialEq, Message)]
struct AnyDetail {}

/// Boots the machine on the assets VIRTAX_TRY_ASSETS names, with the helper
/// `peer` on its boot disk, and begins a command that keeps it running.
async fn machine() -> (Running, VmmClient<Channel>) {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let library = wanted("VIRTAX_TRY_LIBRARY");
    let work = wanted("VIRTAX_TRY_WORK");
    let orders = std::path::Path::new(&work).join("virtax-forwards-vmm.sock");
    let mut running = Running::start(&program, &["--orders", orders.to_str().expect("UTF-8")]);
    let vmm = VmmClient::new(unix(&mut running, &orders).await);
    let (typing, typed_in) = mpsc::channel(1);
    let mut written = vmm
        .clone()
        .console(ReceiverStream::new(typed_in))
        .await
        .expect("the console opens")
        .into_inner();
    tokio::spawn(async move {
        let _typing = typing;
        while let Ok(Some(characters)) = written.message().await {
            print!("{}", String::from_utf8_lossy(&characters.bytes));
        }
    });
    let memory = 1u64 << 30;
    let mut taking = vmm.clone();
    taking
        .take(TakeRequest {
            machine: Some(machine::Machine {
                id: "virtax-forwards".into(),
                cpus: 2,
                memory,
                most: Some(machine::Most { cpus: 2, memory }),
                blocks: vec![machine::Block {
                    name: "boot".into(),
                    volume: "boot".into(),
                }],
                boot: Some(machine::Boot {
                    by: machine::boot::By::Kernel.into(),
                    block: "boot".into(),
                }),
                nets: Vec::new(),
            }),
            fittings: Some(Fittings {
                interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3.into(),
                seen: None,
                boot: Some(fittings::Boot::Kernel(KernelBoot {
                    kernel: wanted("VIRTAX_TRY_KERNEL"),
                    command_line: format!(
                        "console=ttyS0 panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root -- --library {library}"
                    ),
                    initramfs: None,
                })),
                taps: Vec::new(),
                memory: None,
                assets: Some(Assets {
                    from: vec![wanted("VIRTAX_TRY_ASSETS")],
                }),
                files: vec![File {
                    block: "boot".into(),
                    file: wanted("VIRTAX_TRY_BOOT"),
                }],
                state: None,
            }),
        })
        .await
        .expect("the vmm takes the machine");
    taking
        .start(StartRequest { paused: None })
        .await
        .expect("the machine starts");
    let started = Instant::now();
    loop {
        let mut asking = Talk::once(&vmm, "/virtax.init.Root/Which", &init::WhichRequest {}).await;
        match tokio::time::timeout(Duration::from_secs(5), asking.next::<init::WhichAnswer>()).await
        {
            Ok(Ok(Some(_))) => break,
            other => {
                assert!(
                    started.elapsed() < PATIENCE,
                    "init never answered: {other:?}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    let mut begun = Talk::once(
        &vmm,
        "/virtax.init.Init/Begin",
        &init::BeginRequest {
            run: Some(init::Run {
                command: vec!["/bin/sh".into(), "-c".into()],
                args: vec![KEEPING.into()],
                ..Default::default()
            }),
            machine: "virtax-forwards".into(),
            name: Some("virtax-forwards".into()),
            ..Default::default()
        },
    )
    .await;
    begun
        .next::<init::BeginAnswer>()
        .await
        .expect("the machine begins");
    (running, vmm)
}

#[tokio::test]
#[ignore = "boots a machine with init from its assets: needs KVM and the files that VIRTAX_TRY_* name"]
async fn a_forward_through_the_vmm_is_made_as_the_sessions_user() {
    let (_running, vmm) = machine().await;
    let older = optional("VIRTAX_TRY_OLDER").is_some();
    println!(
        "virtax-try: the guest's kernel lets users take ports from {}",
        shell(&vmm, "cat /proc/sys/net/ipv4/ip_unprivileged_port_start")
            .await
            .trim()
    );
    println!(
        "virtax-try: the session's user: {}",
        shell(&vmm, &format!("id {SESSION}")).await.trim()
    );

    let probe = tunnelled(&vmm, socket(PROBE_PLACE), PROBE_USER).await;
    let answered = probe
        .as_ref()
        .map_or_else(said, |_| "a connection".to_owned());
    println!("virtax-try: the probe is answered: {answered}");
    let knows = probe.as_ref().is_err_and(|status| {
        virtax_program::failure_detail::<init::NoSuchUser>(status, "virtax.init.NoSuchUser")
            .is_some()
    });
    if older {
        assert!(
            !knows,
            "an init from before users does not say it has no such user"
        );
        return;
    }
    assert!(knows, "init says no machine has the probe's user");

    let roots = run(&vmm, None, "exec /peer /run/roots.sock 600").await;
    let theirs = run(&vmm, Some(SESSION), "exec /peer /tmp/theirs.sock 600").await;
    until(
        &vmm,
        "test -S /run/roots.sock && test -S /tmp/theirs.sock && echo up",
        "up",
    )
    .await;

    match tunnelled(&vmm, socket("/run/roots.sock"), SESSION).await {
        Ok(_) => panic!("the session's user reached root's socket"),
        Err(status) => {
            println!("virtax-try: root's socket, as {SESSION}: {}", said(&status));
            assert_eq!(status.code(), tonic::Code::NotFound);
        }
    }
    let reached = tunnelled(&vmm, socket("/tmp/theirs.sock"), SESSION)
        .await
        .expect("the session's user reaches their own socket");
    let peer = output(theirs).await;
    println!(
        "virtax-try: the user's own socket, as {SESSION}: {}",
        peer.trim().replace('\n', "; ")
    );
    assert!(
        peer.contains(&format!("peer uid {SESSION_UID} ")),
        "the listener sees the session's user: {peer}"
    );
    drop(reached);
    drop(roots);

    until(
        &vmm,
        "test -e /run/the-commands-own && echo mounted",
        "mounted",
    )
    .await;
    let in_run = run(&vmm, None, "exec /peer /run/app.sock 666").await;
    let behind_link = run(&vmm, None, "exec /peer /run/linked.sock 666").await;
    until(
        &vmm,
        "ln -sf /run/linked.sock /tmp/link.sock; test -S /run/app.sock && test -S /run/linked.sock && echo up",
        "up",
    )
    .await;
    let reached = tunnelled(&vmm, socket("/run/app.sock"), SESSION)
        .await
        .map_err(|status| said(&status));
    println!(
        "virtax-try: a socket a session made in the command's own /run, as {SESSION}: {}",
        reached
            .as_ref()
            .map_or_else(String::clone, |_| "reached".to_owned())
    );
    assert!(
        reached.is_ok(),
        "a socket in the command's own mounts is reached"
    );
    let peer = output(in_run).await;
    assert!(peer.contains(&format!("peer uid {SESSION_UID} ")), "{peer}");
    let linked = tunnelled(&vmm, socket("/tmp/link.sock"), SESSION)
        .await
        .map_err(|status| said(&status));
    println!(
        "virtax-try: /tmp/link.sock, a link to /run/linked.sock in the command's own mounts, as {SESSION}: {}",
        linked
            .as_ref()
            .map_or_else(String::clone, |_| "reached".to_owned())
    );
    assert!(
        linked.is_ok(),
        "a link is followed as the machine's sessions see it"
    );
    let peer = output(behind_link).await;
    assert!(peer.contains(&format!("peer uid {SESSION_UID} ")), "{peer}");
    drop((reached, linked));

    let mut plain = Talk::once(
        &vmm,
        "/virtax.init.Init/Listen",
        &init::ListenRequest {
            at: Some(socket("/tmp/virtax-agent-18f0d1e2c3b4a596-0.sock")),
            r#for: None,
            r#as: None,
        },
    )
    .await;
    match plain.opened().await {
        Ok(()) => panic!("a socket that names no user was listened on"),
        Err(status) => {
            println!(
                "virtax-try: a socket that names no user, as an older gateway asks for its agent: {}",
                said(&status)
            );
            assert!(
                virtax_program::failure_detail::<init::NoUserSaid>(
                    &status,
                    "virtax.init.NoUserSaid"
                )
                .is_some(),
                "{status:?}"
            );
        }
    }

    let low = listened(
        &vmm,
        init::Place {
            at: Some(init::place::At::Port(init::Port {
                port: 80,
                address: None,
            })),
        },
        SESSION,
    )
    .await;
    match low {
        Ok(_) => panic!("the session's user took port 80"),
        Err(status) => {
            println!("virtax-try: port 80, as {SESSION}: {}", said(&status));
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
        }
    }

    let forwarded = listened(&vmm, socket("/tmp/forwarded.sock"), SESSION)
        .await
        .expect("the session's user may make a socket in /tmp");
    let made = shell(&vmm, "stat -c '%u %a' /tmp/forwarded.sock").await;
    println!(
        "virtax-try: a socket listened on as {SESSION}: owner and mode {}",
        made.trim()
    );
    assert_eq!(made.trim(), format!("{SESSION_UID} 600"));
    drop(forwarded);
    until(
        &vmm,
        "test -e /tmp/forwarded.sock && echo there || echo gone",
        "gone",
    )
    .await;
    println!("virtax-try: and it is gone once the listen is cancelled");
}
