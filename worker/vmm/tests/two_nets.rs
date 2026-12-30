//! A machine with two nets, through virtax's own init: a connection from
//! outside to the address of either net is answered, and the answer leaves by
//! the net it came in on. The host's end of each tap takes, as a worker's
//! packet programs do, only what comes from that net's own address (strict
//! reverse path checks), so an answer sent through the other net is dropped.
//! Runs as root in a net namespace of its own, which it makes its taps in.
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
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const GIB: u64 = 1 << 30;

static LOGS: std::sync::Once = std::sync::Once::new();

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn machine(nets: &[(&str, &str)]) -> Machine {
    let boot = Block {
        name: BlockName::from("boot"),
        volume: VolumeName::from("virtax-two-nets"),
    };
    Machine {
        id: MachineId::from("virtax-two-nets"),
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
        nets: nets
            .iter()
            .map(|(name, address)| Net {
                name: NetName::from(*name),
                address: (*address).to_owned().into(),
            })
            .collect(),
    }
}

fn fittings(disk: &Path, taps: &[(&str, &str)]) -> Fittings {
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
        taps: taps
            .iter()
            .map(|(name, tap)| {
                (
                    NetName::from(*name),
                    fitting::Tap {
                        tap: fitting::TapName::from((*tap).to_owned()),
                        largest: fitting::Largest::USUAL,
                    },
                )
            })
            .collect(),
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

const MAIN: (&str, &str) = ("main", "10.64.0.2");
const SIDE: (&str, &str) = ("side", "10.64.1.2");
const TAPS: [(&str, &str); 2] = [("main", "vxn0"), ("side", "vxn1")];
const GATEWAY: &str = "10.64.0.1";
/// Where the connections come from: an address outside the machine's nets,
/// as a client of a public port is.
const CLIENT: &str = "198.51.100.7";
const PORT: u16 = 7000;

/// The host's side, in the namespace the test runs in: a tap for each net,
/// the gateway's address on each, the route to each net's address through
/// its own tap, the client's address, and strict reverse path checks.
fn host() {
    let ip = |arguments: &str| {
        let done = std::process::Command::new("ip")
            .args(arguments.split(' '))
            .status()
            .expect("ip runs");
        assert!(done.success(), "ip {arguments}");
    };
    ip("link set lo up");
    ip(&format!("addr add {CLIENT}/32 dev lo"));
    for ((_, address), (_, tap)) in [MAIN, SIDE].into_iter().zip(TAPS) {
        ip(&format!(
            "tuntap add dev {tap} mode tap multi_queue vnet_hdr"
        ));
        ip(&format!("link set {tap} up"));
        ip(&format!("addr add {GATEWAY}/32 dev {tap}"));
        ip(&format!("route add {address}/32 dev {tap}"));
    }
    for setting in ["all", "default", TAPS[0].1, TAPS[1].1] {
        std::fs::write(format!("/proc/sys/net/ipv4/conf/{setting}/rp_filter"), "1")
            .expect("strict reverse path checks are set");
    }
}

fn settings(nets: &[(&str, &str)]) -> Vec<virtax_init_proto::init::NetSettings> {
    nets.iter()
        .map(|(net, address)| virtax_init_proto::init::NetSettings {
            net: (*net).into(),
            address: (*address).into(),
            gateway: GATEWAY.into(),
            largest: 1500,
            name_servers: Vec::new(),
            routes: Vec::new(),
            // Never carried: it had no address before.
            former: String::new(),
        })
        .collect()
}

/// Begins the machine with `nets`, running a server that answers each
/// connection to its port with a line.
async fn begin(channel: &Channel, nets: &[(&str, &str)]) {
    InitClient::new(channel.clone())
        .begin(BeginRequest {
            run: Some(Run {
                command: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!("while true; do echo answered | nc -l -p {PORT}; done"),
                ],
                ..Run::default()
            }),
            machine: "virtax-two-nets".into(),
            nets: settings(nets),
            ..BeginRequest::default()
        })
        .await
        .expect("the machine begins");
}

/// What a connection from the client to `address` reads, or why it read
/// nothing, tried until the patience runs out.
async fn answer(address: &str) -> Result<String, String> {
    let asked = Instant::now();
    loop {
        let tried = tokio::time::timeout(Duration::from_secs(3), async {
            let socket = tokio::net::TcpSocket::new_v4().map_err(|error| error.to_string())?;
            socket
                .bind(format!("{CLIENT}:0").parse().expect("an address"))
                .map_err(|error| error.to_string())?;
            let mut stream = socket
                .connect(format!("{address}:{PORT}").parse().expect("an address"))
                .await
                .map_err(|error| error.to_string())?;
            let mut said = String::new();
            tokio::io::AsyncReadExt::read_to_string(&mut stream, &mut said)
                .await
                .map_err(|error| error.to_string())?;
            Ok::<_, String>(said.trim().to_owned())
        })
        .await
        .unwrap_or_else(|_| Err("no answer within 3 s".to_owned()));
        match tried {
            Ok(said) if !said.is_empty() => return Ok(said),
            Ok(_) | Err(_) if asked.elapsed() < PATIENCE => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Ok(_) => return Err("an empty answer".to_owned()),
            Err(error) => return Err(error),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs root in a net namespace of its own, KVM, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT (with busybox's nc), VIRTAX_TRY_ASSETS and VIRTAX_TRY_LIBRARY"]
async fn a_connection_to_either_net_is_answered_through_that_net() {
    LOGS.call_once(virtax_program::logs);
    host();
    let directory = tempfile::tempdir().expect("a directory");
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
    let fittings = fittings(&disk, &TAPS);
    let shown = fittings
        .assets
        .as_ref()
        .expect("the machine is given assets")
        .shown(&directory.path().join("assets-cache"))
        .expect("the assets are shown");
    let backing = Backing::File(Arc::new(memory::plain(GIB).expect("its memory")));
    let vm = Arc::new(start(machine(&[MAIN, SIDE]), fittings, &shown, backing, None).await);
    let channel = reached(&vm).await;
    begin(&channel, &[MAIN, SIDE]).await;
    println!(
        "virtax-try: the machine's routes:\n{}\n{}",
        run(&channel, &["ip", "route"]).await,
        run(&channel, &["ip", "rule"]).await
    );

    let first = answer(MAIN.1).await;
    let later = answer(SIDE.1).await;
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine ends");
    assert_eq!(
        first.as_deref(),
        Ok("answered"),
        "a connection to the first net"
    );
    assert_eq!(
        later.as_deref(),
        Ok("answered"),
        "a connection to the later net"
    );
}
