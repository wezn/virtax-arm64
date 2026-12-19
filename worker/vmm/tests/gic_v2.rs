use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineAddress, MachineId, Most, Net,
    NetName, VolumeName,
};
use virtax_storage::storage_server::{self, StorageServer};
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const BOOT: Duration = Duration::from_secs(300);
const UP: &str = "virtax-guest: up";
const VOLUME: &str = "virtax-try-root";
/// The most processors the machine is given, 4 unless VIRTAX_TRY_MOST says
/// another, to the 8 a gic-v2 allows.
fn most() -> u8 {
    let most = optional("VIRTAX_TRY_MOST").map_or(4, |most| {
        most.parse()
            .unwrap_or_else(|_| panic!("VIRTAX_TRY_MOST is not a count: {most}"))
    });
    assert!((2..=8).contains(&most), "VIRTAX_TRY_MOST is 2 to 8");
    most
}

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

#[derive(Default)]
struct Ledger {
    attached: Vec<String>,
    detached: Vec<String>,
}

#[derive(Clone)]
struct StandIn {
    volumes: BTreeSet<String>,
    ledger: Arc<Mutex<Ledger>>,
}

#[tonic::async_trait]
impl storage_server::Storage for StandIn {
    async fn attach(
        &self,
        request: Request<AttachRequest>,
    ) -> Result<Response<AttachAnswer>, Status> {
        let volume = request.into_inner().volume;
        if !self.volumes.contains(&volume) {
            return Err(Status::not_found("no such volume"));
        }
        self.ledger
            .lock()
            .expect("the lock is not poisoned")
            .attached
            .push(volume.clone());
        Ok(Response::new(AttachAnswer {
            attached: volume,
            ..Default::default()
        }))
    }

    async fn detach(
        &self,
        request: Request<DetachRequest>,
    ) -> Result<Response<DetachAnswer>, Status> {
        let volume = request.into_inner().volume;
        self.ledger
            .lock()
            .expect("the lock is not poisoned")
            .detached
            .push(volume.clone());
        Ok(Response::new(DetachAnswer {
            detached: volume,
            ..Default::default()
        }))
    }
}

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn serve_volume(disk: &Path, socket: &Path, queues: u16) -> Daemon {
    let program =
        optional("VIRTAX_TRY_STORAGE_DAEMON").unwrap_or_else(|| "qemu-storage-daemon".into());
    let child = Command::new(program)
        .arg("--blockdev")
        .arg(format!(
            "driver=file,node-name=disk,filename={}",
            disk.display()
        ))
        .arg("--export")
        .arg(format!(
            "type=vhost-user-blk,id=export,node-name=disk,addr.type=unix,addr.path={},writable=on,num-queues={queues}",
            socket.display()
        ))
        .spawn()
        .expect("qemu-storage-daemon starts");
    let started = Instant::now();
    while !socket.exists() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "qemu-storage-daemon never listened"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    Daemon(child)
}

struct Console {
    seen: Arc<Mutex<String>>,
    cursor: usize,
}

impl Console {
    fn open() -> (Self, mpsc::UnboundedSender<Vec<u8>>) {
        let (out, mut written) = mpsc::unbounded_channel::<Vec<u8>>();
        let seen = Arc::new(Mutex::new(String::new()));
        let filling = seen.clone();
        tokio::spawn(async move {
            while let Some(bytes) = written.recv().await {
                let text = String::from_utf8_lossy(&bytes).into_owned();
                print!("{text}");
                filling
                    .lock()
                    .expect("the lock is not poisoned")
                    .push_str(&text);
            }
        });
        (Self { seen, cursor: 0 }, out)
    }

    fn find(&mut self, wanted: &str) -> Option<String> {
        let seen = self.seen.lock().expect("the lock is not poisoned");
        let at = seen[self.cursor..].find(wanted)?;
        let end = self.cursor + at + seen[self.cursor + at..].find('\n')?;
        let line = seen[self.cursor + at..end].trim_end().to_owned();
        self.cursor = end;
        Some(line)
    }

    async fn wait(&mut self, wanted: &str) -> String {
        let started = Instant::now();
        loop {
            if let Some(line) = self.find(wanted) {
                return line;
            }
            assert!(
                started.elapsed() < BOOT,
                "the machine never wrote {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn run(&mut self, vm: &Vm, command: &str, mark: &str) -> String {
        type_line(
            vm,
            &format!("echo virtax-try: {mark}-$((40 + 2)) $({command})"),
        )
        .await;
        self.wait(&format!("virtax-try: {mark}-42")).await
    }
}

async fn type_line(vm: &Vm, line: &str) {
    let line = format!("{line}\n");
    let mut rest = line.as_bytes();
    while !rest.is_empty() {
        rest = &rest[vm.type_in(rest)..];
        if !rest.is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn ping(address: &str) {
    let output = Command::new("ping")
        .args(["-c", "3", "-W", "2", address])
        .output()
        .expect("ping runs");
    assert!(output.status.success(), "the host cannot reach the machine");
    println!("{}", String::from_utf8_lossy(&output.stdout));
}

fn uptime(line: &str) -> f64 {
    line.split_whitespace()
        .nth(2)
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or_else(|| panic!("no uptime in {line:?}"))
}

fn machine(memory: u64, address: Option<&str>) -> Machine {
    let root = Block {
        name: BlockName::from("root"),
        volume: VolumeName::from(VOLUME),
    };
    Machine {
        id: MachineId::from("virtax-try-gic-v2"),
        cpus: 1,
        memory: Bytes(memory),
        most: Most {
            cpus: u32::from(most()),
            memory: Bytes(memory),
        },
        blocks: Blocks {
            first: root,
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: BlockName::from("root"),
        },
        nets: address
            .map(|address| Net {
                name: NetName::from("eth0"),
                address: MachineAddress::from(address),
            })
            .into_iter()
            .collect(),
    }
}

fn start(
    machine: &Machine,
    fittings: &Fittings,
    backing: &Backing,
    storage: &Storage,
    out: mpsc::UnboundedSender<Vec<u8>>,
    state: Option<&virtax_vmm::proto::saved::State>,
) -> (Vm, mpsc::UnboundedReceiver<Ending>) {
    let (endings, ended) = mpsc::unbounded_channel();
    let setup = Setup {
        machine,
        fittings,
        memory: backing,
        storage,
        assets: None,
        out,
        endings,
    };
    let beginning = match state {
        Some(state) => Beginning::Carry(state),
        None => Beginning::Boot,
    };
    (
        Vm::start(setup, beginning).expect("the machine starts"),
        ended,
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with a gic-v2: needs root, an arm64 host whose KVM gives a GICv2, qemu-storage-daemon and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_machine_with_a_gic_v2_boots_carries_on_and_resizes() {
    virtax_program::logs();
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("root.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let blocks = directory.path().join("blocks.sock");
    let vhost: PathBuf = directory.path().join("vhost");
    std::fs::create_dir(&vhost).unwrap();
    let size = 512 << 20;
    let _daemon = serve_volume(
        &disk,
        &virtax_vmm::storage::socket(&vhost, &VolumeName::from(VOLUME)),
        u16::from(most()),
    );

    let ledger = Arc::new(Mutex::new(Ledger::default()));
    let stop = CancellationToken::new();
    let serving = {
        let (blocks, stop) = (blocks.clone(), stop.clone());
        let router = Server::builder().add_service(StorageServer::new(StandIn {
            volumes: BTreeSet::from([VOLUME.to_owned()]),
            ledger: ledger.clone(),
        }));
        tokio::spawn(async move { virtax_program::serve_unix(router, &blocks, stop).await })
    };
    while !blocks.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let storage = Storage::new(&blocks, tokio::runtime::Handle::current());

    let network = optional("VIRTAX_TRY_TAP").map(|tap| (tap, wanted("VIRTAX_TRY_ADDRESS")));
    let machine = machine(size, network.as_ref().map(|(_, address)| address.as_str()));
    let mut command_line = String::from("console=ttyS0 root=/dev/vda rw init=/init panic=-1");
    if let Some((_, address)) = &network {
        command_line.push_str(&format!(" virtax_address={address}"));
    }
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV2,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: kernel.into(),
            command_line,
            initramfs: None,
        },
        taps: network
            .iter()
            .map(|(tap, _)| {
                (
                    NetName::from("eth0"),
                    fitting::Tap {
                        tap: fitting::TapName::from(tap.clone()),
                        largest: fitting::Largest::USUAL,
                    },
                )
            })
            .collect(),
        memory: None,
        files: Default::default(),
        state: None,
        assets: None,
    };
    let module = optional("VIRTAX_TRY_MODULE").map(|_| {
        let control = virtax_host_module::Control::open().expect("the host module is loaded");
        let own = virtax_host_module::MemoryLayerName::try_from(format!(
            "virtax-carry-{}",
            std::process::id()
        ))
        .unwrap();
        let region = control.create(Bytes(size), &[], &own).unwrap().unwrap();
        let name =
            virtax_host_module::MemoryName::try_from(format!("virtax-try-{}", std::process::id()))
                .unwrap();
        control.map(&region.name, &name, Bytes(0)).unwrap().unwrap();
        println!(
            "virtax-try: the machine's memory is {name} in the host module, region {}",
            region.name
        );
        (control, region, name)
    });
    let backing = match &module {
        Some((_, _, name)) => Backing::Module(name.clone()),
        None => Backing::File(Arc::new(memory::plain(size).unwrap())),
    };

    let (mut console, out) = Console::open();
    let first = {
        let (machine, fittings, backing, storage) = (
            machine.clone(),
            fittings.clone(),
            backing.clone(),
            storage.clone(),
        );
        tokio::task::spawn_blocking(move || {
            start(&machine, &fittings, &backing, &storage, out, None)
        })
        .await
        .unwrap()
    };
    let (vm, _ended) = first;
    let up = console.wait(UP).await;
    println!("\nvirtax-try: booted from the storage server's disk: {up}");
    let frame = console
        .run(&vm, "dmesg | grep -c 'GICv2m: range'", "frame")
        .await;
    assert_eq!(frame.split_whitespace().nth(2), Some("1"), "{frame}");
    let messages = console
        .run(
            &vm,
            "grep -E 'MSI|v2m' /proc/interrupts | awk '{s += $2} END {print NR, s}'",
            "messages",
        )
        .await;
    println!("virtax-try: the machine's message interrupts, lines and taken: {messages}");
    let taken: u64 = messages
        .split_whitespace()
        .nth(3)
        .and_then(|taken| taken.parse().ok())
        .unwrap_or(0);
    assert!(
        taken > 0,
        "no message interrupt came through the frame: {messages}"
    );
    let kept = console
        .run(
            &vm,
            "dd if=/dev/urandom of=/kept bs=1M count=4 2>/dev/null && sync && sha256sum /kept",
            "kept",
        )
        .await;
    let before = uptime(&console.run(&vm, "cat /proc/uptime", "uptime").await);
    if let Some((_, address)) = &network {
        ping(address);
    }

    let paused = Instant::now();
    vm.pause();
    let pausing = paused.elapsed();
    let saved = Instant::now();
    let state = vm.save().expect("the machine is saved");
    let saving = saved.elapsed();
    let bytes = virtax_vmm::saved::encode(&state);
    let resumed = Instant::now();
    vm.resume().expect("the machine resumes");
    let resuming = resumed.elapsed();
    println!(
        "\nvirtax-try: pause {pausing:?}, save {saving:?} ({} bytes), resume {resuming:?}: {:?} in all",
        bytes.len(),
        pausing + saving + resuming
    );
    console.run(&vm, "echo resumed", "resumed").await;
    if let Some((_, address)) = &network {
        ping(address);
    }

    type_line(
        &vm,
        "(while true; do dd if=/dev/urandom of=/load bs=64k count=256 conv=fsync 2>/dev/null; cat /load >/dev/null; done) &",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved again"),
    ))
    .unwrap();
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    {
        let ledger = ledger.lock().unwrap();
        assert_eq!(ledger.attached, [VOLUME]);
        assert_eq!(ledger.detached, [VOLUME]);
    }
    println!("\nvirtax-try: the first machine is gone and its block detached");

    let (mut console, out) = Console::open();
    let carried = Instant::now();
    let (vm, _ended) = tokio::task::spawn_blocking(move || {
        start(&machine, &fittings, &backing, &storage, out, Some(&state))
    })
    .await
    .unwrap();
    println!(
        "\nvirtax-try: carried on from the state in {:?}",
        carried.elapsed()
    );
    let after = uptime(&console.run(&vm, "cat /proc/uptime", "carried").await);
    assert!(
        after >= before,
        "the machine started again: {after} < {before}"
    );
    assert!(console.find(UP).is_none(), "the machine booted again");
    if let Some((_, address)) = &network {
        ping(address);
    }
    let errors = console
        .run(
            &vm,
            "kill %1; wait; sync; echo 3 >/proc/sys/vm/drop_caches; dmesg | grep -ciE 'i/o error|ext4-fs error|blk_update'",
            "errors",
        )
        .await;
    assert_eq!(errors.split_whitespace().nth(2), Some("0"), "{errors}");
    let again = console.run(&vm, "sha256sum /kept", "kept").await;
    assert_eq!(
        again.split_whitespace().nth(2),
        kept.split_whitespace().nth(2),
        "the disk lost what was written"
    );
    console
        .run(
            &vm,
            "dd if=/dev/zero of=/more bs=1M count=8 2>/dev/null && sync && ls -la /more",
            "wrote",
        )
        .await;
    println!("\nvirtax-try: the machine went on where it was, uptime {before} then {after}");
    let vm = Arc::new(vm);
    // The vmm gives or takes a processor and the machine starts or stops it
    // by PSCI: the guest module does that on being told, and this machine,
    // which has none, does it by hand.
    for (cpus, by_hand) in [(most(), 1), (1, 0)] {
        let asked = Instant::now();
        let resizing = vm.clone();
        let resized = tokio::task::spawn_blocking(move || resizing.resize_processors(cpus));
        // As the module would, once the vmm has asked.
        tokio::time::sleep(Duration::from_millis(500)).await;
        // The vmm takes processors back one at a time, the highest first.
        let mut order: Vec<String> = (1..most()).map(|cpu| cpu.to_string()).collect();
        if by_hand == 0 {
            order.reverse();
        }
        let order = order.join(" ");
        type_line(
            &vm,
            &format!(
                "for cpu in {order}; do echo {by_hand} >/sys/devices/system/cpu/cpu$cpu/online; sleep 1; done"
            ),
        )
        .await;
        resized.await.unwrap().expect("the processors change");
        let took = asked.elapsed();
        let wanted = match cpus {
            1 => "0".to_owned(),
            _ => format!("0-{}", cpus - 1),
        };
        let started = Instant::now();
        let online = loop {
            let online = console
                .run(&vm, "cat /sys/devices/system/cpu/online", "online")
                .await;
            if online.split_whitespace().nth(2) == Some(wanted.as_str())
                || started.elapsed() > Duration::from_secs(30)
            {
                break online;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        println!("virtax-try: resized to {cpus} in {took:?}: {online}");
        assert_eq!(online.split_whitespace().nth(2), Some(wanted.as_str()));
        if cpus == most() {
            // The timer's PPI reaches every processor: the CPU mask a GICv2's
            // PPIs carry in the tree.
            let timer = console
                .run(
                    &vm,
                    "sleep 1; grep arch_timer /proc/interrupts | tr -s ' '",
                    "timer",
                )
                .await;
            println!("virtax-try: the timer on each processor: {timer}");
            let counts: Vec<u64> = timer
                .split_whitespace()
                .skip(3)
                .take(usize::from(cpus))
                .map(|count| count.parse().unwrap_or(0))
                .collect();
            assert_eq!(counts.len(), usize::from(cpus), "{timer}");
            assert!(counts.iter().all(|count| *count > 0), "{timer}");
            stopped_by_itself(&mut console, &vm, cpus).await;
        }
        if let Some((_, address)) = &network {
            ping(address);
        }
    }
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    assert_eq!(ledger.lock().unwrap().detached.len(), 2);
    if let Some((control, region, _)) = &module {
        control.remove(&region.name).unwrap().unwrap();
        println!("virtax-try: the region is given up");
    }
    stop.cancel();
    serving.await.unwrap().unwrap();
}

/// The machine stops its highest processor by itself (PSCI CPU_OFF), and a
/// shrink by one then takes it at once: nothing waits for the machine to
/// give up a processor it no longer runs (worker/vmm/vmm.ts, orders.resize).
async fn stopped_by_itself(console: &mut Console, vm: &Arc<Vm>, cpus: u8) {
    let highest = cpus - 1;
    let fewer = format!("0-{}", highest - 1);
    console
        .run(
            vm,
            &format!(
                "echo 0 >/sys/devices/system/cpu/cpu{highest}/online; cat /sys/devices/system/cpu/online"
            ),
            "stopped",
        )
        .await;
    let asked = Instant::now();
    let resizing = vm.clone();
    tokio::task::spawn_blocking(move || resizing.resize_processors(highest))
        .await
        .expect("the resize ends")
        .expect("the processors change");
    let took = asked.elapsed();
    let size = vm.size();
    let online = console
        .run(vm, "cat /sys/devices/system/cpu/online", "online")
        .await;
    println!(
        "virtax-try: the machine stopped processor {highest} by itself; a shrink to {highest} answered in {took:?}, the vmm has {} processors: {online}",
        size.cpus
    );
    assert!(
        took < Duration::from_secs(2),
        "the shrink waited for a processor the machine no longer runs: {took:?}"
    );
    assert_eq!(size.cpus, u32::from(highest));
    assert_eq!(online.split_whitespace().nth(2), Some(fewer.as_str()));
}
