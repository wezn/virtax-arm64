use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, Net, NetName, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::proto::saved::Kind;
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::hotplug::Ejected;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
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
                started.elapsed() < PATIENCE,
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

fn start(
    machine: &Machine,
    fittings: &Fittings,
    backing: &Backing,
    storage: &Storage,
    out: mpsc::UnboundedSender<Vec<u8>>,
    state: Option<&virtax_vmm::proto::saved::State>,
) -> Vm {
    let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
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
    if std::env::var("VIRTAX_TRY_PAUSED").is_ok() && state.is_some() {
        return Vm::start_paused(setup, beginning).expect("the machine comes up paused");
    }
    Vm::start(setup, beginning).expect("the machine starts")
}

const ADDRESSES: &str = "cat /sys/class/net/*/address | tr '\\n' ' '";

fn tap(name: &str) -> fitting::Tap {
    fitting::Tap {
        tap: fitting::TapName::from(name.to_owned()),
        largest: fitting::Largest::USUAL,
    }
}

fn net(name: &str, address: &str) -> Net {
    Net {
        name: NetName::from(name),
        address: address.into(),
    }
}

async fn until_seen(console: &mut Console, vm: &Vm, wanted: &str, gone: &str) -> String {
    let started = Instant::now();
    loop {
        let seen = console.run(vm, ADDRESSES, "addresses").await;
        if seen.contains(wanted) && (gone.is_empty() || !seen.contains(gone)) {
            return seen;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "the machine never showed {wanted} without {gone:?}: {seen}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with nets: needs root, KVM, the taps and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT, VIRTAX_TRY_TAPS"]
async fn a_machine_booted_by_kernel_keeps_its_net_when_carried_on_and_nets_plug_in_and_out() {
    virtax_program::logs();
    let taps: Vec<String> = wanted("VIRTAX_TRY_TAPS")
        .split(',')
        .map(str::to_owned)
        .collect();
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let size = 512 << 20;
    let boot = BlockName::from("boot");
    let mut machine = Machine {
        id: MachineId::from("virtax-inside-replug"),
        cpus: 2,
        memory: Bytes(size),
        most: Most {
            cpus: 2,
            memory: Bytes(size),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-replug"),
            },
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: boot.clone(),
        },
        nets: vec![net("eth0", "10.64.0.3")],
    };
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: "console=ttyS0 root=/dev/vda rw init=/init panic=-1".into(),
            initramfs: None,
        },
        taps: [(NetName::from("eth0"), tap(&taps[0]))].into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let backing = Backing::File(Arc::new(memory::plain(size).unwrap()));

    let (mut console, out) = Console::open();
    let vm = {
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
    console.wait(UP).await;
    let before = console.run(&vm, ADDRESSES, "addresses").await;
    println!("\nvirtax-try: booted with {before}");
    assert!(before.contains("02:00:0a:40:00:03"), "{before}");

    vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .unwrap();
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    machine.nets = vec![net("eth0", "10.64.0.2")];
    let (mut console, out) = Console::open();
    let carried = Instant::now();
    let vm = {
        let (machine, fittings, backing, storage) = (
            machine.clone(),
            fittings.clone(),
            backing.clone(),
            storage.clone(),
        );
        tokio::task::spawn_blocking(move || {
            start(&machine, &fittings, &backing, &storage, out, Some(&state))
        })
        .await
        .unwrap()
    };
    if std::env::var("VIRTAX_TRY_PAUSED").is_ok() {
        type_line(&vm, "echo virtax-try: awake-$((40 + 2))").await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            console.find("virtax-try: awake-42").is_none(),
            "a machine started paused ran"
        );
        println!("\nvirtax-try: started paused from the state: 3 s later it has run nothing");
        vm.resume().expect("the machine resumes");
        let awake = console.wait("virtax-try: awake-42").await;
        println!("virtax-try: resumed, it answers what was typed while it was paused: {awake}");
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let after = until_seen(&mut console, &vm, "02:00:0a:40:00:03", "02:00:0a:40:00:02").await;
    println!(
        "\nvirtax-try: carried on under 10.64.0.2 and {:?} later the machine keeps its device, {after}; init changes it in place",
        carried.elapsed()
    );
    let logged = console
        .run(
            &vm,
            "dmesg | grep -iE 'acpiphp|virtio_net|pci 0000:00:0' | tail -8 | tr '\\n' '|'",
            "logged",
        )
        .await;
    println!("virtax-try: the kernel logged {logged}");

    let vm = Arc::new(vm);
    let plugged = {
        let (vm, tap) = (vm.clone(), tap(&taps[1]));
        tokio::task::spawn_blocking(move || vm.plug_net(&net("eth1", "10.64.0.9"), &tap))
            .await
            .unwrap()
    };
    plugged.expect("a net is plugged in");
    let with = until_seen(&mut console, &vm, "02:00:0a:40:00:09", "").await;
    println!("virtax-try: plugged in eth1, the machine has {with}");
    let asked = Instant::now();
    let ejected = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.unplug(Kind::Net, "eth1"))
            .await
            .unwrap()
            .expect("the net is unplugged")
    };
    println!(
        "virtax-try: unplugging eth1 took {:?}: {ejected:?}",
        asked.elapsed()
    );
    assert_eq!(ejected, Ejected::ByTheMachine);
    let without = until_seen(&mut console, &vm, "02:00:0a:40:00:03", "02:00:0a:40:00:09").await;
    println!("virtax-try: after the unplug the machine has {without}");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}
