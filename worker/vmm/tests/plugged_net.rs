//! A net plugged into and taken from a running arm64 machine, through
//! virtax's own init and the guest module from its assets, which takes the
//! slots' notices: the guest finds the coming net, it carries packets to the
//! host's end of its tap, and the guest lets it go when it is taken away.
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
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, Net, NetName, VolumeName,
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

fn machine() -> Machine {
    let boot = Block {
        name: BlockName::from("boot"),
        volume: VolumeName::from("virtax-inside-plugged-net"),
    };
    Machine {
        id: MachineId::from("virtax-inside-plugged-net"),
        cpus: 2,
        memory: Bytes(GIB),
        most: Most {
            cpus: 2,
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
        let (out, mut written) = mpsc::unbounded_channel::<Vec<u8>>();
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
    let channel = virtax_vmm::call::channel(vm.connector());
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
            written::Written::Errors(_) | written::Written::Taken(_) => {}
        }
    }
    output.trim().to_owned()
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

/// The interface the machine's kernel gives the net whose address is `mac`,
/// or an empty string when it has none.
async fn interface(channel: &Channel, mac: &str) -> String {
    run(
        channel,
        &[
            "sh",
            "-c",
            &format!("for i in /sys/class/net/*; do [ \"$(cat $i/address)\" = {mac} ] && echo ${{i##*/}}; done; true"),
        ],
    )
    .await
}

async fn until_interface(channel: &Channel, mac: &str, there: bool, when: &str) -> String {
    let asked = Instant::now();
    loop {
        let name = interface(channel, mac).await;
        if name.is_empty() != there {
            println!(
                "virtax-try: {when}: the net is {} after {:?}",
                if there { name.as_str() } else { "gone" },
                asked.elapsed()
            );
            return name;
        }
        assert!(
            asked.elapsed() < PATIENCE,
            "{when}: the machine never {} the net",
            if there { "found" } else { "let go of" }
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets and plugs a net into it: needs root, KVM, the tap VIRTAX_TRY_TAP whose host end is VIRTAX_TRY_HOST, VIRTAX_TRY_ADDRESS, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_net_is_plugged_into_a_running_machine_carries_packets_and_is_taken_away() {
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
    let vm = Arc::new(start(machine(), fittings, &shown, backing, None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-plugged-net".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until_it_plugs(&vm, true, "booted").await;

    let address = wanted("VIRTAX_TRY_ADDRESS");
    let octets: Vec<u8> = address
        .split('.')
        .map(|octet| octet.parse().expect("an address"))
        .collect();
    let mac = format!(
        "02:00:{:02x}:{:02x}:{:02x}:{:02x}",
        octets[0], octets[1], octets[2], octets[3]
    );
    let net = Net {
        name: NetName::from("eth0"),
        address: address.clone().into(),
    };
    let tap = fitting::Tap {
        tap: fitting::TapName::from(wanted("VIRTAX_TRY_TAP")),
        largest: fitting::Largest::USUAL,
    };
    {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.plug_net(&net, &tap))
            .await
            .expect("the plug ends")
            .expect("the net is plugged");
    }
    let name = until_interface(&channel, &mac, true, "plugged").await;
    let ping = run(
        &channel,
        &[
            "sh",
            "-c",
            &format!(
                "ip addr add {address}/24 dev {name} && ip link set {name} up && ping -c 3 -W 2 {} 2>&1 | grep -o '[0-9]* packets received'",
                wanted("VIRTAX_TRY_HOST")
            ),
        ],
    )
    .await;
    println!("virtax-try: the plugged net, pinging the host: {ping}");
    assert!(
        ping.starts_with('3') || ping.starts_with('2'),
        "the net carries packets: {ping}"
    );

    let ejected = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || {
            format!(
                "{:?}",
                vm.unplug(Kind::Net, "eth0").expect("the net is taken away")
            )
        })
        .await
        .expect("the unplug ends")
    };
    println!("virtax-try: taken away: {ejected}");
    assert_eq!(ejected, "ByTheMachine", "the guest let the net go itself");
    until_interface(&channel, &mac, false, "taken away").await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}

/// A disk whose unplug is answered Kept (the machine's patience spent before
/// its guest let go: here a patience of 1 µs, set for tests), then let go by
/// the guest late: that late eject completes the unplug. The vmm is told the
/// disk's kind and name, the guest no longer has it, and a second unplug finds
/// no such device.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_disk_let_go_late_after_its_unplug_was_kept_completes_that_unplug() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let late = directory.path().join("late.img");
    std::fs::write(&late, vec![7u8; 1 << 20]).expect("the late disk is made");
    let fittings = fittings(&disk);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));
    let vm = Arc::new(start(machine(), fittings, &shown, backing, None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-plugged-net".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until_it_plugs(&vm, true, "booted").await;
    let (telling, told) = std::sync::mpsc::channel();
    vm.on_let_go_late(Arc::new(move |kind, name| {
        let _ = telling.send((kind, name));
    }));
    let block = Block {
        name: BlockName::from("late"),
        volume: VolumeName::from("late"),
    };
    {
        let (vm, late) = (vm.clone(), late.clone());
        tokio::task::spawn_blocking(move || {
            let storage = Storage::new(
                Path::new("/nowhere/no-storage.sock"),
                tokio::runtime::Handle::current(),
            );
            vm.plug_block(&block, Some(&late.into()), &storage)
        })
        .await
        .expect("the plug ends")
        .expect("the disk is plugged");
    }
    let present = || async {
        run(&channel, &["sh", "-c", "for d in /sys/block/*; do cat $d/serial 2>/dev/null; echo; done | grep -c '^late$' || true"]).await
    };
    let asked = Instant::now();
    while present().await != "1" {
        assert!(
            asked.elapsed() < PATIENCE,
            "the machine never found the disk"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    virtax_vmm::vm::hotplug::testing::eject_patience(Some(Duration::from_micros(1)));
    let ejected = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.unplug(Kind::Block, "late"))
            .await
            .expect("the unplug ends")
            .expect("the unplug is answered")
    };
    virtax_vmm::vm::hotplug::testing::eject_patience(None);
    println!("virtax-try: the unplug, its patience spent at once: {ejected:?}");
    assert_eq!(ejected, virtax_vmm::vm::hotplug::Ejected::Kept);
    let (kind, name) = told
        .recv_timeout(Duration::from_secs(10))
        .expect("the late eject is told");
    println!("virtax-try: let go late: {kind:?} {name}");
    assert_eq!((kind, name.as_str()), (Kind::Block, "late"));
    let asked = Instant::now();
    while present().await != "0" {
        assert!(asked.elapsed() < PATIENCE, "the machine kept the disk");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let again = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.unplug(Kind::Block, "late"))
            .await
            .expect("the unplug ends")
    };
    assert!(
        matches!(again, Err(virtax_vmm::vm::Unplugging::Missing(_))),
        "a second unplug finds no such device: {again:?}"
    );
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}

/// A machine carried on with a disk plugged into it while it ran: its
/// memory and processors still grow when asked. The carrying vmm makes its
/// devices in the machine's order, the plugged disk among its blocks, so the
/// memory device is made in another slot than the one the machine knows it
/// in; the vmm finds it by its name, and the machine hears of its new size.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with init and the guest module from its assets: needs KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_machine_carried_on_with_a_plugged_disk_still_grows_its_memory_and_processors() {
    LOGS.call_once(virtax_program::logs);
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let late = directory.path().join("late.img");
    std::fs::write(&late, vec![7u8; 1 << 20]).expect("the late disk is made");
    let mut fitted = fittings(&disk);
    let shown = fitted
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(2 * GIB).expect("its memory")));
    let mut roomy = machine();
    roomy.cpus = 1;
    roomy.most = Most {
        cpus: 2,
        memory: Bytes(2 * GIB),
    };
    let vm = Arc::new(start(roomy.clone(), fitted.clone(), &shown, backing.clone(), None).await);
    let channel = reached(&vm).await;
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/sleep".into(), "3600".into()],
                ..Run::default()
            }),
            machine: "virtax-inside-plugged-net".into(),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
    until_it_plugs(&vm, true, "booted").await;
    let block = Block {
        name: BlockName::from("late"),
        volume: VolumeName::from("late"),
    };
    {
        let (vm, late, block) = (vm.clone(), late.clone(), block.clone());
        tokio::task::spawn_blocking(move || {
            let storage = Storage::new(
                Path::new("/nowhere/no-storage.sock"),
                tokio::runtime::Handle::current(),
            );
            vm.plug_block(&block, Some(&late.into()), &storage)
        })
        .await
        .expect("the plug ends")
        .expect("the disk is plugged");
    }
    vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .expect("the state comes back as it was saved");
    drop(channel);
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");

    roomy.blocks.rest.push(block);
    fitted.files.insert(BlockName::from("late"), late.into());
    let vm = Arc::new(start(roomy, fitted, &shown, backing, Some(state)).await);
    let channel = reached(&vm).await;
    let total = || async {
        run(
            &channel,
            &["sh", "-c", "awk '/MemTotal/ {print $2}' /proc/meminfo"],
        )
        .await
        .parse::<u64>()
        .expect("kB")
    };
    let before = total().await;
    {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || {
            vm.resize_memory(2 * GIB).expect("the memory changes");
            vm.resize_processors(2).expect("the processors change");
        })
        .await
        .expect("the resize ends");
    }
    let asked = Instant::now();
    let (after, online) = loop {
        let after = total().await;
        let online = run(&channel, &["cat", "/sys/devices/system/cpu/online"]).await;
        if (after > before + 512 * 1024 && online == "0-1")
            || asked.elapsed() > Duration::from_secs(20)
        {
            break (after, online);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    println!(
        "virtax-try: carried on with a plugged disk, grown to 2 and 2 GiB: MemTotal {before} -> {after} kB, online {online}, after {:?}",
        asked.elapsed()
    );
    assert!(
        after > before + 512 * 1024,
        "the machine's memory grew: {before} -> {after} kB"
    );
    assert_eq!(online, "0-1", "the machine's processors came online");
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
}
