//! A machine resized through virtax's own init, with the guest module from its
//! assets: on arm64 the module brings the processors given online and takes
//! the others offline, and shows them; on x86-64 the kernel takes a processor
//! away on ACPI's notice and init brings each one that comes online. And the
//! command such a machine runs, started in a working directory its image does
//! not have, which init makes.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tonic::transport::Channel;
use virtax_init_proto::init::init_client::InitClient;
use virtax_init_proto::init::root_client::RootClient;
use virtax_init_proto::init::{BeginRequest, ExecRequest, Run, WhichRequest, Written, written};
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::assets::{Assets, Shown};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const GIB: u64 = 1 << 30;

static LOGS: std::sync::Once = std::sync::Once::new();

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn machine(cpus: u32) -> Machine {
    let boot = Block {
        name: BlockName::from("boot"),
        volume: VolumeName::from("virtax-inside-resized"),
    };
    Machine {
        id: MachineId::from("virtax-inside-resized"),
        cpus,
        memory: Bytes(GIB),
        most: Most {
            cpus: 4,
            memory: Bytes(GIB),
        },
        blocks: Blocks {
            first: boot,
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: BlockName::from("boot"),
        },
        nets: Vec::new(),
    }
}

fn fittings(disk: &Path) -> Fittings {
    Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: format!(
                "console=ttyS0 panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root -- --library {}",
                wanted("VIRTAX_TRY_LIBRARY")
            ),
            initramfs: None,
        },
        taps: Default::default(),
        memory: None,
        files: [(BlockName::from("boot"), disk.to_path_buf().into())]
            .into_iter()
            .collect(),
        state: None,
        assets: Some(Assets {
            from: vec![wanted("VIRTAX_TRY_ASSETS").into()],
        }),
    }
}

async fn start(
    machine: Machine,
    fittings: Fittings,
    shown: &Shown,
    backing: Backing,
    state: Option<virtax_vmm::proto::saved::State>,
) -> Vm {
    let storage = Storage::new(
        Path::new("/nowhere/no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let mapping = shown.mapping();
    tokio::task::spawn_blocking(move || {
        let (out, mut written) = virtax_vmm::vm::serial::output();
        std::thread::spawn(move || {
            while let Some(bytes) = written.blocking_recv() {
                print!("{}", String::from_utf8_lossy(&bytes));
            }
        });
        let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
        let beginning = match &state {
            Some(state) => Beginning::Carry(state),
            None => Beginning::Boot,
        };
        Vm::start(
            Setup {
                machine: &machine,
                fittings: &fittings,
                memory: &backing,
                storage: &storage,
                assets: Some(mapping),
                out,
                endings,
            },
            beginning,
        )
        .expect("the machine starts")
    })
    .await
    .expect("the machine was started")
}

/// Init's channel, once its root answers.
async fn reached(vm: &Vm) -> Channel {
    let channel = virtax_vmm::call::channel(vm.connector(), vm.paused()).channel();
    let asked = Instant::now();
    loop {
        match tokio::time::timeout(
            Duration::from_secs(5),
            RootClient::new(channel.clone()).which(WhichRequest {}),
        )
        .await
        {
            Ok(Ok(_)) => return channel,
            _ if asked.elapsed() < PATIENCE => tokio::time::sleep(Duration::from_millis(500)).await,
            failed => panic!("init never answered: {failed:?}"),
        }
    }
}

/// What `command` writes, run by init in the machine.
async fn run(channel: &Channel, command: &[&str]) -> String {
    let request = ExecRequest {
        command: command.iter().map(|word| (*word).to_owned()).collect(),
        ..ExecRequest::default()
    };
    let mut answers = InitClient::new(channel.clone())
        .exec(tokio_stream::iter(vec![request]))
        .await
        .expect("the command starts")
        .into_inner();
    let mut output = String::new();
    while let Some(Written {
        written: Some(said),
    }) = answers.message().await.expect("the command runs")
    {
        match said {
            written::Written::Output(bytes) => output.push_str(&String::from_utf8_lossy(&bytes)),
            written::Written::Exited(_) => break,
            written::Written::Errors(_)
            | written::Written::Taken(_)
            | written::Written::Joined(_)
            | written::Written::Missed(_) => {}
        }
    }
    output.trim().to_owned()
}

/// Waits until the machine's kernel has exactly `online` processors online,
/// and says what the machine and, on arm64, its guest module say then.
async fn until(channel: &Channel, vm: &Vm, when: &str, online: &str) {
    let asked = Instant::now();
    let seen = loop {
        let seen = run(channel, &["cat", "/sys/devices/system/cpu/online"]).await;
        if seen == online || asked.elapsed() > Duration::from_secs(20) {
            break seen;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let given = if cfg!(target_arch = "aarch64") {
        Some(run(channel, &["cat", "/sys/kernel/virtax/processors"]).await)
    } else {
        None
    };
    let used = run(channel, &["nproc"]).await;
    println!(
        "virtax-try: {when}: the vmm has {} processors; online {seen} after {:?}; the module gives {}; nproc {used}",
        vm.size().cpus,
        asked.elapsed(),
        given.as_deref().unwrap_or("nothing (x86-64)")
    );
    assert_eq!(seen, online, "{when}: the processors online");
    if let Some(given) = given {
        assert_eq!(given, online, "{when}: the processors the guest module has");
    }
}

async fn resize(vm: &Arc<Vm>, cpus: u8) {
    let vm = vm.clone();
    tokio::task::spawn_blocking(move || vm.resize_processors(cpus).expect("the processors change"))
        .await
        .expect("the resize ends");
}

/// A working directory the image has not, as etcd's image names
/// /var/lib/etcd: init makes it, with what is missing above it, root's and
/// 0755, and the command starts there.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT (with no /var/lib/etcd), VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_command_starts_in_a_working_directory_its_image_has_not() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let fittings = fittings(&disk);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));
    let vm = Arc::new(start(machine(1), fittings, &shown, backing, None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    "pwd > /started-in; sleep 3600".into(),
                ],
                workdir: Some("/var/lib/etcd".into()),
                ..Run::default()
            }),
            machine: "virtax-inside-workdir".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    let asked = Instant::now();
    let started = loop {
        let started = run(&channel, &["sh", "-c", "cat /started-in 2>/dev/null"]).await;
        if !started.is_empty() || asked.elapsed() > PATIENCE {
            break started;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let made = run(&channel, &["stat", "-c", "%a %u:%g", "/var/lib/etcd"]).await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
    assert_eq!(started, "/var/lib/etcd", "the command started in it");
    assert_eq!(made, "755 0:0", "root's, 0755");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn init_runs_a_machine_resized_and_carried_on_at_its_size() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let fittings = fittings(&disk);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));

    let vm = Arc::new(start(machine(1), fittings.clone(), &shown, backing.clone(), None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-resized".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until(&channel, &vm, "booted at 1", "0").await;
    for (cpus, online) in [(2, "0-1"), (4, "0-3"), (1, "0"), (4, "0-3")] {
        resize(&vm, cpus).await;
        until(&channel, &vm, &format!("resized to {cpus}"), online).await;
    }

    let _ = vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .expect("the state comes back as it was saved");
    drop(channel);
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");

    let vm = Arc::new(start(machine(4), fittings, &shown, backing, Some(state)).await);
    let channel = reached(&vm).await;
    until(&channel, &vm, "carried on at 4", "0-3").await;
    resize(&vm, 1).await;
    until(&channel, &vm, "shrunk after carrying on", "0").await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}

/// A machine saved while its vmm waits for it to give up a processor, then
/// carried on, ends at the processors the carrying vmm holds: never at
/// something in between. The machine is paused first, so the shrink is
/// caught in the middle for certain.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_machine_saved_in_the_middle_of_a_shrink_ends_at_the_processors_its_vmm_holds() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let fittings = fittings(&disk);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));

    let vm = Arc::new(start(machine(4), fittings.clone(), &shown, backing.clone(), None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-resized".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until(&channel, &vm, "booted at 4", "0-3").await;

    let _ = vm.pause();
    let shrinking = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.resize_processors(1))
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save()
            .expect("the machine is saved in the middle of its shrink"),
    ))
    .expect("the state comes back as it was saved");
    shrinking
        .await
        .expect("the shrink ends")
        .expect("a shrink the paused machine never answers ends all the same");
    println!(
        "virtax-try: the paused machine gave nothing up; its vmm has {} processors after the shrink",
        vm.size().cpus
    );
    drop(channel);
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");

    let vm = Arc::new(start(machine(4), fittings, &shown, backing, Some(state)).await);
    let channel = reached(&vm).await;
    let held = vm.size().cpus;
    println!(
        "virtax-try: carried on from the state taken mid-shrink: the vmm holds {held} processors"
    );
    let online = match held {
        1 => "0".to_owned(),
        held => format!("0-{}", held - 1),
    };
    until(&channel, &vm, "carried on mid-shrink", &online).await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}

/// A machine saved while a processor it asked to start (PSCI CPU_ON, answered
/// SUCCESS) has not run yet, then carried on: the processor starts in the
/// carrying vmm and the machine has it online. The start is held, by a hook
/// for tests, until the pause wakes the processor, so the save is taken
/// exactly in that window.
#[cfg(target_arch = "aarch64")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_machine_saved_while_a_processor_it_started_has_not_run_has_it_online_where_carried_on() {
    use virtax_vmm::vm::arch::testing;
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let fittings = fittings(&disk);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));

    let vm = Arc::new(start(machine(1), fittings.clone(), &shown, backing.clone(), None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-resized".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until(&channel, &vm, "booted at 1", "0").await;

    testing::hold_starts(true);
    let held = testing::held_starts();
    resize(&vm, 2).await;
    let asked = Instant::now();
    while testing::held_starts() == held {
        assert!(
            asked.elapsed() < Duration::from_secs(5),
            "the machine never asked to start processor 1"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save()
            .expect("the machine is saved with a start in flight"),
    ))
    .expect("the state comes back as it was saved");
    testing::hold_starts(false);
    println!("virtax-try: saved with processor 1's start answered and not yet run");
    drop(channel);
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");

    let vm = Arc::new(start(machine(2), fittings, &shown, backing, Some(state)).await);
    let channel = reached(&vm).await;
    let carried = Instant::now();
    until(&channel, &vm, "carried on with the start in flight", "0-1").await;
    let took = carried.elapsed();
    let failed = run(
        &channel,
        &[
            "sh",
            "-c",
            "dmesg | grep -c 'failed to come online' || true",
        ],
    )
    .await;
    assert_eq!(
        failed, "0",
        "the machine's own start of processor 1 failed and was asked again"
    );
    assert!(
        took < Duration::from_secs(2),
        "processor 1 came online only after {took:?}: its first start was lost"
    );
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}
