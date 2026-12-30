//! A disk plugged into and taken from a running arm64 machine, through
//! virtax's own init and the guest module from its assets, which takes the
//! slots' notices: the vmm lets a device be plugged only while the module says
//! it takes them, the guest finds a coming disk and lets a going one go, a
//! machine carried on keeps its plugged disk, once the module is gone the vmm
//! refuses again, and a module loaded again finds a disk plugged meanwhile.
#![cfg(target_arch = "aarch64")]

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
use virtax_vmm::proto::saved::Kind;
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const GIB: u64 = 1 << 30;

static LOGS: std::sync::Once = std::sync::Once::new();

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn machine(cpus: u32, plugged: bool) -> Machine {
    let boot = Block {
        name: BlockName::from("boot"),
        volume: VolumeName::from("virtax-inside-plugged"),
    };
    Machine {
        id: MachineId::from("virtax-inside-plugged"),
        cpus,
        memory: Bytes(GIB),
        most: Most {
            cpus: 4,
            memory: Bytes(GIB),
        },
        blocks: Blocks {
            first: boot,
            rest: if plugged {
                vec![Block {
                    name: BlockName::from("late"),
                    volume: VolumeName::from("late"),
                }]
            } else {
                Vec::new()
            },
        },
        boot: Boot {
            by: By::Kernel,
            block: BlockName::from("boot"),
        },
        nets: Vec::new(),
    }
}

fn fittings(disk: &Path, late: &Path) -> Fittings {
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
        files: [
            (BlockName::from("boot"), disk.to_path_buf().into()),
            (BlockName::from("late"), late.to_path_buf().into()),
        ]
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

/// The name the machine's kernel gives the disk named `block` (its serial),
/// or an empty string when it has none.
async fn named(channel: &Channel, block: &str) -> String {
    run(
        channel,
        &[
            "sh",
            "-c",
            &format!("for d in /sys/block/*; do [ \"$(cat $d/serial 2>/dev/null)\" = {block} ] && echo ${{d##*/}}; done; true"),
        ],
    )
    .await
}

/// Waits until the machine's kernel has the disk named `block`, or has it no
/// more (`there`), and says its name then.
async fn seen(channel: &Channel, block: &str, there: bool, when: &str) -> String {
    let asked = Instant::now();
    loop {
        let name = named(channel, block).await;
        if name.is_empty() != there {
            println!(
                "virtax-try: {when}: {block} is {} after {:?}",
                if there { name.as_str() } else { "gone" },
                asked.elapsed()
            );
            return name;
        }
        assert!(
            asked.elapsed() < PATIENCE,
            "{when}: the machine never {} {block}",
            if there { "found" } else { "let go of" }
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Where the vmm puts slot n's BAR (vm/mod.rs: arch::bars(), the arm64
/// layout's MMIO32, plus BAR for each slot after the first).
const BARS: u64 = 0x4000_0000;
const BAR: u64 = 0x8000;

/// That the guest's kernel keeps the BAR of the disk named `block` where the
/// vmm set it, as the host is probe-only: read from sysfs, its device's slot
/// from its PCI address.
async fn bar_kept(channel: &Channel, name: &str) {
    let said = run(
        channel,
        &[
            "sh",
            "-c",
            &format!(
                "d=$(readlink -f /sys/block/{name}/device/..); basename $d; head -n 1 $d/resource | cut -d ' ' -f 1"
            ),
        ],
    )
    .await;
    let mut lines = said.lines();
    let address = lines.next().expect("the disk's PCI address");
    let slot = u64::from_str_radix(&address[8..10], 16).expect("its slot");
    let bar = u64::from_str_radix(lines.next().expect("its BAR").trim_start_matches("0x"), 16)
        .expect("its BAR is a number");
    println!("virtax-try: {name} is {address}, slot {slot}, its BAR at {bar:#x}");
    assert_eq!(
        bar,
        BARS + (slot - 1) * BAR,
        "the guest keeps the BAR where the vmm set it"
    );
}

async fn until_it_plugs(vm: &Arc<Vm>, plugs: bool, when: &str) {
    let asked = Instant::now();
    while vm.plugs() != plugs {
        assert!(
            asked.elapsed() < PATIENCE,
            "{when}: the vmm never said it {} plug",
            if plugs { "may" } else { "may not" }
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "virtax-try: {when}: the vmm {} plug, after {:?}",
        if plugs { "may" } else { "may not" },
        asked.elapsed()
    );
}

async fn plug(vm: &Arc<Vm>, late: &Path) {
    let vm = vm.clone();
    let late = late.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let storage = Storage::new(
            Path::new("/nowhere/no-storage.sock"),
            tokio::runtime::Handle::current(),
        );
        vm.plug_block(
            &Block {
                name: BlockName::from("late"),
                volume: VolumeName::from("late"),
            },
            Some(&late.into()),
            &storage,
        )
        .expect("the disk is plugged")
    })
    .await
    .expect("the plug ends");
}

async fn unplug(vm: &Arc<Vm>) -> String {
    let vm = vm.clone();
    tokio::task::spawn_blocking(move || {
        format!(
            "{:?}",
            vm.unplug(Kind::Block, "late")
                .expect("the disk is taken away")
        )
    })
    .await
    .expect("the unplug ends")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_disk_is_plugged_into_a_running_machine_and_taken_away() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let late = directory.path().join("late.img");
    std::fs::write(&late, b"plugged while it runs\n".repeat(1 << 16))
        .expect("the late disk is made");
    let fittings = fittings(&disk, &late);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));

    let vm = Arc::new(
        start(
            machine(2, false),
            fittings.clone(),
            &shown,
            backing.clone(),
            None,
        )
        .await,
    );
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-plugged".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until_it_plugs(&vm, true, "booted").await;

    plug(&vm, &late).await;
    let name = seen(&channel, "late", true, "plugged").await;
    bar_kept(&channel, &name).await;
    let read = run(&channel, &["sh", "-c", &format!("head -c 22 /dev/{name}")]).await;
    assert_eq!(read, "plugged while it runs");
    println!("virtax-try: the plugged disk reads {read:?}");

    let ejected = unplug(&vm).await;
    println!("virtax-try: taken away: {ejected}");
    assert_eq!(ejected, "ByTheMachine", "the guest let the disk go itself");
    seen(&channel, "late", false, "taken away").await;

    plug(&vm, &late).await;
    let name = seen(&channel, "late", true, "plugged again").await;
    bar_kept(&channel, &name).await;
    assert_eq!(unplug(&vm).await, "ByTheMachine");
    seen(&channel, "late", false, "taken away again").await;

    run(&channel, &["rmmod", "virtax_guest"]).await;
    until_it_plugs(&vm, false, "its module unloaded").await;

    // Plugged while no module takes the slots (between the vmm's look and
    // a module loaded again): the module scans bus 0 as it loads, so the
    // guest finds the disk with no notice of it.
    plug(&vm, &late).await;
    run(&channel, &["insmod", "/virtax/kernel/virtax_guest.ko"]).await;
    until_it_plugs(&vm, true, "its module loaded again").await;
    let name = seen(
        &channel,
        "late",
        true,
        "plugged while no module took the slots",
    )
    .await;
    bar_kept(&channel, &name).await;
    assert_eq!(unplug(&vm).await, "ByTheMachine");
    seen(
        &channel,
        "late",
        false,
        "taken away after the module came back",
    )
    .await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_machine_carried_on_keeps_its_plugged_disk() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let late = directory.path().join("late.img");
    std::fs::write(&late, b"plugged while it runs\n".repeat(1 << 16))
        .expect("the late disk is made");
    let fittings = fittings(&disk, &late);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));

    let vm = Arc::new(
        start(
            machine(2, false),
            fittings.clone(),
            &shown,
            backing.clone(),
            None,
        )
        .await,
    );
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-plugged".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until_it_plugs(&vm, true, "booted").await;

    plug(&vm, &late).await;
    seen(&channel, "late", true, "plugged").await;
    let _ = vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .expect("the state comes back as it was saved");
    drop(channel);
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
    let vm = Arc::new(start(machine(2, true), fittings, &shown, backing, Some(state)).await);
    let channel = reached(&vm).await;
    until_it_plugs(&vm, true, "carried on").await;
    let name = seen(&channel, "late", true, "carried on").await;
    let read = run(&channel, &["sh", "-c", &format!("head -c 22 /dev/{name}")]).await;
    assert_eq!(
        read, "plugged while it runs",
        "the carried machine still reads its plugged disk"
    );
    assert_eq!(unplug(&vm).await, "ByTheMachine");
    seen(&channel, "late", false, "taken away after carrying on").await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}
