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

const BOOT: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";
const VOLUME: &str = "virtax-try-root";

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
    fn open() -> (Self, virtax_vmm::vm::serial::Output) {
        let (out, mut written) = virtax_vmm::vm::serial::output();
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

fn machine(cpus: u32, memory: u64, address: Option<&str>) -> Machine {
    let root = Block {
        name: BlockName::from("root"),
        volume: VolumeName::from(VOLUME),
    };
    Machine {
        id: MachineId::from("virtax-try"),
        cpus,
        memory: Bytes(memory),
        most: Most {
            cpus,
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
    out: virtax_vmm::vm::serial::Output,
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
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM, qemu-storage-daemon and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_machine_saved_while_paused_carries_on_from_its_state() {
    virtax_program::logs();
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("root.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let blocks = directory.path().join("blocks.sock");
    let vhost: PathBuf = directory.path().join("vhost");
    std::fs::create_dir(&vhost).unwrap();
    let cpus = 2;
    let size = 512 << 20;
    let _daemon = serve_volume(
        &disk,
        &virtax_vmm::storage::socket(&vhost, &VolumeName::from(VOLUME)),
        2,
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
    let machine = machine(
        cpus,
        size,
        network.as_ref().map(|(_, address)| address.as_str()),
    );
    let mut command_line = String::from("console=ttyS0 root=/dev/vda rw init=/init panic=-1");
    if let Some((_, address)) = &network {
        command_line.push_str(&format!(" virtax_address={address}"));
    }
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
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
    let _ = vm.pause();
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
    let _ = vm.pause();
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
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    assert_eq!(ledger.lock().unwrap().detached.len(), 2);
    if let Some((control, region, _)) = &module {
        control.remove(&region.name).unwrap().unwrap();
        println!("virtax-try: the region is given up");
    }
    stop.cancel();
    serving.await.unwrap().unwrap();
}

/// The serial port raises nothing while a paused machine's state is read:
/// what is typed in once the state is being taken waits for the port, and
/// goes in only after, so that the port's state and the interrupt
/// controllers' agree.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM, qemu-storage-daemon and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn what_is_typed_in_while_the_state_is_read_goes_in_only_after() {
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
        1,
    );
    let stop = CancellationToken::new();
    let serving = {
        let (blocks, stop) = (blocks.clone(), stop.clone());
        let router = Server::builder().add_service(StorageServer::new(StandIn {
            volumes: BTreeSet::from([VOLUME.to_owned()]),
            ledger: Arc::default(),
        }));
        tokio::spawn(async move { virtax_program::serve_unix(router, &blocks, stop).await })
    };
    while !blocks.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let storage = Storage::new(&blocks, tokio::runtime::Handle::current());
    let machine = machine(4, size, None);
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: kernel.into(),
            command_line: String::from("console=ttyS0 root=/dev/vda rw init=/init panic=-1"),
            initramfs: None,
        },
        taps: Default::default(),
        memory: None,
        files: Default::default(),
        state: None,
        assets: None,
    };
    let backing = Backing::File(Arc::new(memory::plain(size).unwrap()));
    let (mut console, out) = Console::open();
    let (vm, _ended) = tokio::task::spawn_blocking(move || {
        start(&machine, &fittings, &backing, &storage, out, None)
    })
    .await
    .unwrap();
    console.wait(UP).await;
    let _ = vm.pause();
    let typing = std::sync::atomic::AtomicBool::new(true);
    let (typed, (began, ended)) = std::thread::scope(|scope| {
        let typer = scope.spawn(|| {
            let mut typed = Vec::new();
            while typing.load(std::sync::atomic::Ordering::SeqCst) {
                let at = Instant::now();
                vm.type_in(b"x");
                typed.push((at, Instant::now()));
            }
            typed
        });
        std::thread::sleep(Duration::from_millis(50));
        let began = Instant::now();
        vm.save().expect("the machine is saved");
        let ended = Instant::now();
        std::thread::sleep(Duration::from_millis(20));
        typing.store(false, std::sync::atomic::Ordering::SeqCst);
        (typer.join().unwrap(), (began, ended))
    });
    let took = ended - began;
    println!("\nvirtax-try: the state was read in {took:?}");
    assert!(
        took >= Duration::from_millis(1),
        "the state is read in {took:?}, too short to tell"
    );
    // The port is the save's within 200 µs of its start (the one typing
    // that may hold it then is a few microseconds long), and is let go a
    // few microseconds before the save returns.
    let within: Vec<_> = typed
        .iter()
        .filter(|(at, done)| {
            *at > began + Duration::from_micros(200) && *done + Duration::from_micros(100) < ended
        })
        .collect();
    assert!(
        within.is_empty(),
        "{} typings went in while the state was read, in {took:?}",
        within.len()
    );
    assert!(
        typed
            .iter()
            .any(|(at, _)| *at > began + Duration::from_millis(1)),
        "something was typed while the state was read"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    stop.cancel();
    let _ = serving.await;
}

/// An edge raised on an IOAPIC pin while a paused machine's state is read,
/// between the read of its interrupt controllers and of its processors, is
/// in the state taken: in the IOAPIC's own, or in the local APIC it was
/// delivered to. KVM's read of the IOAPIC leaves out what it delivered, so
/// read after the processors' APICs such an edge would be in neither.
#[cfg(target_arch = "x86_64")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root, KVM, and VIRTAX_TRY_KERNEL / VIRTAX_TRY_ROOT"]
async fn an_edge_raised_while_the_state_is_read_is_in_the_state_taken() {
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
        1,
    );
    let stop = CancellationToken::new();
    let _serving = {
        let (blocks, stop) = (blocks.clone(), stop.clone());
        let router = Server::builder().add_service(StorageServer::new(StandIn {
            volumes: BTreeSet::from([VOLUME.to_owned()]),
            ledger: Arc::default(),
        }));
        tokio::spawn(async move { virtax_program::serve_unix(router, &blocks, stop).await })
    };
    while !blocks.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let storage = Storage::new(&blocks, tokio::runtime::Handle::current());
    let machine = machine(2, size, None);
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: kernel.into(),
            command_line: String::from("console=ttyS0 root=/dev/vda rw init=/init panic=-1"),
            initramfs: None,
        },
        taps: Default::default(),
        memory: None,
        files: Default::default(),
        state: None,
        assets: None,
    };
    let backing = Backing::File(Arc::new(memory::plain(size).unwrap()));
    let (mut console, out) = Console::open();
    let (vm, _ended) = tokio::task::spawn_blocking(move || {
        start(&machine, &fittings, &backing, &storage, out, None)
    })
    .await
    .unwrap();
    console.wait(UP).await;
    let _ = vm.pause();
    // The serial port's pin, an edge the guest routes to a processor.
    const PIN: u32 = 4;
    virtax_vmm::vm::save_testing::set(Some(Box::new(|vm| {
        vm.set_irq_line(PIN, true).expect("raised");
        vm.set_irq_line(PIN, false).expect("lowered");
    })));
    let state = vm.save().expect("the state is taken");
    virtax_vmm::vm::save_testing::set(None);
    let chip = |bytes: &[u8]| -> kvm_bindings::kvm_irqchip {
        assert_eq!(
            bytes.len(),
            std::mem::size_of::<kvm_bindings::kvm_irqchip>()
        );
        // SAFETY: the bytes are a kvm_irqchip the vmm saved, of its size.
        unsafe { std::ptr::read_unaligned(bytes.as_ptr().cast()) }
    };
    let chips = state.chips.expect("its chips");
    let ioapic = chips
        .irqchips
        .iter()
        .map(|bytes| chip(bytes))
        .find(|chip| chip.chip_id == kvm_bindings::KVM_IRQCHIP_IOAPIC)
        .expect("the IOAPIC");
    // SAFETY: an IOAPIC's chip holds the IOAPIC's state.
    let ioapic = unsafe { ioapic.chip.ioapic };
    // SAFETY: each entry of the redirection table is a u64.
    let entry = unsafe { ioapic.redirtbl[PIN as usize].bits };
    assert_eq!(entry >> 16 & 1, 0, "the guest routes the pin: {entry:#x}");
    let vector = usize::try_from(entry & 0xff).unwrap();
    let in_ioapic = ioapic.irr & (1 << PIN) != 0;
    let in_an_apic = state.processors.iter().any(|processor| {
        let lapic = &processor.lapic;
        [0x200, 0x100].iter().any(|base| {
            let at = base + vector / 32 * 16;
            let word = u32::from_le_bytes(lapic[at..at + 4].try_into().unwrap());
            word & (1 << (vector % 32)) != 0
        })
    });
    assert!(
        in_ioapic || in_an_apic,
        "the edge raised while the state was read is in neither the IOAPIC (irr {:#x}) nor any processor's APIC (vector {vector})",
        ioapic.irr
    );
    drop(vm);
    stop.cancel();
}
