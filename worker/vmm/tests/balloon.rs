use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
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
    Vm::start(setup, beginning).expect("the machine starts")
}

const GIB: u64 = 1 << 30;

fn held(file: &std::fs::File) -> u64 {
    (std::os::unix::fs::MetadataExt::blocks(
        &file.metadata().expect("the memory's file has metadata"),
    ) * 512)
        >> 20
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn a_machine_gives_back_the_memory_it_frees() {
    virtax_program::logs();
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let size = 2 * GIB;
    let boot = BlockName::from("boot");
    let machine = Machine {
        id: MachineId::from("virtax-inside-balloon"),
        cpus: 1,
        memory: Bytes(size),
        most: Most {
            cpus: 1,
            memory: Bytes(size),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-balloon"),
            },
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: boot.clone(),
        },
        nets: Vec::new(),
    };
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: "console=ttyS0 root=/dev/vda rw init=/init panic=-1".into(),
            initramfs: None,
        },
        taps: Default::default(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let memory = Arc::new(memory::plain(size).unwrap());
    let backing = Backing::File(memory.clone());
    let (mut console, out) = Console::open();
    let vm = tokio::task::spawn_blocking(move || {
        start(&machine, &fittings, &backing, &storage, out, None)
    })
    .await
    .unwrap();
    console.wait(UP).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let before = held(&memory);
    println!("\nvirtax-try: booted, the host holds {before} MiB for the machine's memory");
    console
        .run(
            &vm,
            "mount -t tmpfs -o size=1200m tmpfs /mnt && dd if=/dev/zero of=/mnt/touched bs=1M count=1024 2>/dev/null && free -m | grep Mem",
            "touched",
        )
        .await;
    let peak = held(&memory);
    println!("virtax-try: the guest touched 1 GiB, the host holds {peak} MiB");
    console
        .run(
            &vm,
            "rm /mnt/touched && umount /mnt && free -m | grep Mem",
            "freed",
        )
        .await;
    let freed = std::time::Instant::now();
    let mut after = held(&memory);
    while after > before + 256 && freed.elapsed() < Duration::from_secs(30) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        after = held(&memory);
    }
    println!(
        "virtax-try: {:?} after the guest freed it, the host holds {after} MiB; the guest reported {} MiB free in all",
        freed.elapsed(),
        vm.given_back() >> 20
    );
    assert!(peak >= before + 900, "the guest did not touch its memory");
    assert!(
        after <= before + 256,
        "the freed memory did not come back to the host"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}
