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
const UP: &str = "listening on vsock port 7410";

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

const ROOT_PORT: u32 = 7410;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn the_first_connection_after_carrying_on_is_answered_at_once() {
    virtax_program::logs();
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let size = 512 << 20;
    let boot = BlockName::from("boot");
    let machine = Machine {
        id: MachineId::from("virtax-inside-carry-call"),
        cpus: 1,
        memory: Bytes(size),
        most: Most {
            cpus: 1,
            memory: Bytes(size),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-carry-call"),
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
    let backing = Backing::File(Arc::new(memory::plain(size).unwrap()));
    for round in 1..=5 {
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
        let open = vm
            .connector()
            .connect(ROOT_PORT)
            .await
            .expect("a connection before the capture");
        let also = vm
            .connector()
            .connect(ROOT_PORT)
            .await
            .expect("another before the capture");
        vm.pause();
        let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
            &vm.save().expect("the machine is saved"),
        ))
        .unwrap();
        drop((open, also));
        tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

        let (_console, out) = Console::open();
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
        tokio::time::sleep(Duration::from_millis(300)).await;
        let asked = Instant::now();
        let first = vm.connector().connect(ROOT_PORT).await;
        let took = asked.elapsed();
        println!(
            "\nvirtax-try: round {round}: the first connection after carrying on: {} in {took:?}",
            if first.is_ok() { "answered" } else { "failed" }
        );
        assert!(
            first.is_ok() && took < Duration::from_secs(2),
            "the first connection hung"
        );
        tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    }
}
