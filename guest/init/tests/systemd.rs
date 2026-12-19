use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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

const PATIENCE: Duration = Duration::from_secs(120);
const GRACE: f64 = 30.0;

type Boots = Arc<AtomicUsize>;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn words(name: &str) -> Vec<String> {
    wanted(name).split_whitespace().map(str::to_owned).collect()
}

async fn call<A: Message + Default>(
    vmm: &mut VmmClient<Channel>,
    method: &str,
    request: &impl Message,
) -> Result<Vec<A>, tonic::Status> {
    let said = CallRequest {
        method: method.to_owned(),
        said: Some(Characters {
            bytes: request.encode_to_vec(),
        }),
    };
    let mut answers = vmm.call(tokio_stream::once(said)).await?.into_inner();
    let mut all = Vec::new();
    while let Some(characters) = answers.message().await? {
        all.push(A::decode(characters.bytes.as_slice()).expect("an answer decodes"));
    }
    Ok(all)
}

async fn one<A: Message + Default>(
    vmm: &mut VmmClient<Channel>,
    method: &str,
    request: &impl Message,
) -> Result<A, tonic::Status> {
    call::<A>(vmm, method, request)
        .await?
        .pop()
        .ok_or_else(|| tonic::Status::internal(format!("{method} gave no answer")))
}

struct Ran {
    output: String,
    exited: Option<init::exited::Exited>,
}

async fn exec(vmm: &mut VmmClient<Channel>, script: &str) -> Result<Ran, tonic::Status> {
    let request = init::ExecRequest {
        command: vec!["/bin/sh".into(), "-c".into(), format!("{script} 2>&1")],
        ..Default::default()
    };
    let mut ran = Ran {
        output: String::new(),
        exited: None,
    };
    for written in call::<init::Written>(vmm, "/virtax.init.Init/Exec", &request).await? {
        match written.written {
            Some(init::written::Written::Output(bytes) | init::written::Written::Errors(bytes)) => {
                ran.output.push_str(&String::from_utf8_lossy(&bytes));
            }
            Some(init::written::Written::Exited(exited)) => ran.exited = exited.exited,
            Some(init::written::Written::Taken(_)) | None => {}
        }
    }
    Ok(ran)
}

async fn shown(vmm: &mut VmmClient<Channel>, what: &str, script: &str) -> String {
    let ran = exec(vmm, script).await.expect("the command runs inside");
    println!("virtax-try: {what}:");
    for line in ran.output.lines() {
        println!("virtax-try:   {line}");
    }
    ran.output
}

async fn phase(vmm: &mut VmmClient<Channel>) -> machine::Phase {
    match vmm
        .holding(HoldingRequest {})
        .await
        .expect("the vmm says what it holds")
        .into_inner()
        .holding
    {
        Some(holding_answer::Holding::Busy(busy)) => busy.phase(),
        _ => machine::Phase::Stopped,
    }
}

async fn answers(vmm: &mut VmmClient<Channel>) -> Duration {
    let started = Instant::now();
    loop {
        let which = tokio::time::timeout(
            Duration::from_secs(5),
            one::<init::WhichAnswer>(vmm, "/virtax.init.Root/Which", &init::WhichRequest {}),
        )
        .await;
        if let Ok(Ok(_)) = which {
            return started.elapsed();
        }
        assert!(started.elapsed() < PATIENCE, "init never answered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn begun() -> init::BeginRequest {
    init::BeginRequest {
        run: Some(init::Run {
            command: words("VIRTAX_TRY_COMMAND"),
            stop_signal: optional("VIRTAX_TRY_STOP_SIGNAL"),
            ..Default::default()
        }),
        env: HashMap::from([(
            "PATH".to_owned(),
            b"/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".to_vec(),
        )]),
        machine: "virtax-inside-systemd".into(),
        name: Some("virtax-inside-systemd".into()),
        ..Default::default()
    }
}

async fn begin(vmm: &mut VmmClient<Channel>) {
    one::<init::BeginAnswer>(vmm, "/virtax.init.Init/Begin", &begun())
        .await
        .expect("the machine begins");
}

async fn running(vmm: &mut VmmClient<Channel>) -> (Duration, String) {
    let started = Instant::now();
    loop {
        let state = exec(vmm, "systemctl is-system-running")
            .await
            .map(|ran| ran.output.trim().to_owned())
            .unwrap_or_default();
        if state == "running" || state == "degraded" {
            return (started.elapsed(), state);
        }
        assert!(
            started.elapsed() < PATIENCE,
            "systemd never came up: {state}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn boot_id(vmm: &mut VmmClient<Channel>) -> String {
    exec(vmm, "cat /proc/sys/kernel/random/boot_id")
        .await
        .expect("the boot id is read")
        .output
        .trim()
        .to_owned()
}

async fn up(vmm: &mut VmmClient<Channel>, boots: &Boots, boot: usize, why: &str) -> String {
    let started = Instant::now();
    while boots.load(Ordering::Relaxed) < boot {
        assert!(
            started.elapsed() < PATIENCE,
            "the machine never booted again"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let answered = answers(vmm).await;
    begin(vmm).await;
    let (took, state) = running(vmm).await;
    let id = boot_id(vmm).await;
    println!(
        "virtax-try: {why}: init answered after {answered:?}; systemctl is-system-running says {state} {took:?} after begin; boot {id}"
    );
    id
}

async fn until(vmm: &mut VmmClient<Channel>, wanted: machine::Phase) -> Duration {
    let started = Instant::now();
    while phase(vmm).await != wanted {
        assert!(
            started.elapsed() < PATIENCE,
            "the machine is never {wanted:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    started.elapsed()
}

#[tokio::test]
#[ignore = "boots a systemd image with init: needs KVM and the files that VIRTAX_TRY_* name"]
async fn a_system_manager_runs_as_the_command() {
    let work = wanted("VIRTAX_TRY_WORK");
    let orders = std::path::Path::new(&work).join("virtax-inside-systemd.sock");
    let cache = std::path::Path::new(&work).join("assets-cache");
    let mut process = Running::start(
        &wanted("VIRTAX_TRY_VMM"),
        &[
            "--orders",
            orders.to_str().expect("a path in UTF-8"),
            "--assets",
            cache.to_str().expect("a path in UTF-8"),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut process, &orders).await);
    let (_typing, typed_in) = mpsc::channel(1);
    let mut console = vmm
        .console(ReceiverStream::new(typed_in))
        .await
        .expect("the console opens")
        .into_inner();
    let log = std::path::Path::new(&work).join("console.log");
    let boots: Boots = Arc::new(AtomicUsize::new(0));
    let booting = Arc::clone(&boots);
    tokio::spawn(async move {
        use std::io::Write;
        let mut file = std::fs::File::create(log).expect("the console log");
        let mut line = Vec::new();
        while let Ok(Some(characters)) = console.message().await {
            let _ = file.write_all(&characters.bytes);
            for byte in characters.bytes {
                if byte != b'\n' {
                    line.push(byte);
                    continue;
                }
                if String::from_utf8_lossy(&line).contains("Run /init/root as init process") {
                    booting.fetch_add(1, Ordering::Relaxed);
                }
                line.clear();
            }
        }
    });

    let memory = 2u64 << 30;
    let library = wanted("VIRTAX_TRY_LIBRARY");
    vmm.take(TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-inside-systemd".into(),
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
    vmm.start(StartRequest { paused: None })
        .await
        .expect("the machine starts");

    let first = up(&mut vmm, &boots, 1, "the machine boots").await;
    shown(
        &mut vmm,
        "systemctl status",
        "systemctl status --no-pager | head -12",
    )
    .await;
    shown(
        &mut vmm,
        "what the system manager sees",
        "echo pid1: $(cat /proc/1/comm); \
         echo detect-virt: $(systemd-detect-virt); \
         echo environment of pid 1: $(tr '\\0' '\\n' < /proc/1/environ | grep -E '^(container|TERM|HOSTNAME|HOME|PATH)=' | sort | tr '\\n' ' '); \
         echo cgroup of pid 1: $(cat /proc/1/cgroup); \
         echo cgroup mount: $(findmnt -no FSTYPE,OPTIONS /sys/fs/cgroup); \
         echo controllers: $(cat /sys/fs/cgroup/cgroup.controllers); \
         echo cgroup of this exec: $(cat /proc/self/cgroup); \
         echo open files: $(ulimit -n); \
         echo hostname: $(hostname) / $(cat /etc/hostname); \
         echo hosts: $(tr '\\n' ' ' < /etc/hosts); \
         echo exec environment: $(env | grep -E '^(container|SHELL|SYSTEMD_IGNORE_CHROOT|LANG|XDG_RUNTIME_DIR)=' | sort | tr '\\n' ' '); \
         mount -t tmpfs virtax-exec /mnt && echo a mount made by exec is seen by the command: $(grep -c virtax-exec /proc/1/mountinfo); \
         echo failed units: $(systemctl list-units --failed --no-legend --plain | awk '{print $1}' | tr '\\n' ' ')",
    )
    .await;

    let asked = Instant::now();
    let _ = tokio::time::timeout(Duration::from_secs(10), exec(&mut vmm, "systemctl reboot")).await;
    let second = up(&mut vmm, &boots, 2, "after systemctl reboot, begun again").await;
    println!(
        "virtax-try: systemctl reboot brought the machine back in {:?}, a new boot: {}",
        asked.elapsed(),
        first != second
    );
    assert_ne!(first, second);

    let asked = Instant::now();
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        exec(&mut vmm, "systemctl poweroff"),
    )
    .await;
    let off = until(&mut vmm, machine::Phase::Stopped).await;
    println!(
        "virtax-try: systemctl poweroff left the machine {:?} after {:?}",
        phase(&mut vmm).await,
        asked.elapsed().max(off)
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(phase(&mut vmm).await, machine::Phase::Stopped);
    println!("virtax-try: and it stays stopped");

    vmm.start(StartRequest { paused: None })
        .await
        .expect("the machine starts again");
    up(&mut vmm, &boots, 3, "started again").await;
    let asked = Instant::now();
    let stopped = one::<init::StopAnswer>(
        &mut vmm,
        "/virtax.init.Init/Stop",
        &init::StopRequest { grace: GRACE },
    )
    .await
    .expect("init stops");
    let took = asked.elapsed();
    println!(
        "virtax-try: a stop with {GRACE}s of grace and the stop signal {:?} ended the command in {took:?}",
        optional("VIRTAX_TRY_STOP_SIGNAL").unwrap_or_else(|| "TERM".to_owned())
    );
    assert!(stopped.stopped);
    let lines = call::<init::Line>(
        &mut vmm,
        "/virtax.init.Init/Logs",
        &init::LogsRequest {
            follow: Some(false),
            tail: Some(6),
        },
    )
    .await
    .expect("the logs are read");
    for line in lines {
        println!("virtax-try:   the command wrote: {}", line.line);
    }
    vmm.stop(StopRequest { grace: None })
        .await
        .expect("the machine stops");
    process.stop().await;
}
