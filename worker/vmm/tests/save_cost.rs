//! What holding a machine still and taking its state cost, step by step: the
//! pause, each device's quiet and save, each processor, the interrupt
//! controllers and the encoding, for a machine with real vhost-user disks and
//! a net, idle and busy.

use std::collections::BTreeMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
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
use virtax_storage::vhost;
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest};
use virtax_vmm::fitting::{self, Fittings, Largest, Tap, TapName};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, memory};

const UP: &str = "virtax-guest: up";
const COMMAND_LINE: &str =
    "console=ttyS0 root=/dev/vda rw init=/init panic=-1 virtax_address=10.99.0.2";
const WRITER: &str = "(i=0; while true; do dd if=/dev/urandom of=/w.$((i % 8)) bs=64k count=8 conv=fsync 2>/dev/null; i=$((i + 1)); done) &";
const ROUNDS: usize = 7;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn number(name: &str, otherwise: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(otherwise)
}

struct FileBlock {
    file: Arc<File>,
    size: u64,
}

impl vhost::Block for FileBlock {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        self.size
    }

    fn read(&self, at: u64, into: &mut [u8]) -> std::io::Result<()> {
        self.file.read_exact_at(into, at)
    }

    fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
        self.file.write_all_at(data, at)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> std::io::Result<()> {
        let zeroes = vec![0u8; usize::try_from(len).map_err(std::io::Error::other)?];
        self.file.write_all_at(&zeroes, at)
    }

    fn discard(&self, _at: u64, _len: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        self.file.sync_data()
    }
}

struct Plenty;

impl vhost::Room for Plenty {
    fn free(&self) -> std::io::Result<vhost::Free> {
        Ok(vhost::Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

/// A storage server that serves each of its volumes from a file, on the
/// socket the vmm looks for it at, once attached.
#[derive(Clone)]
struct Served {
    files: Arc<BTreeMap<String, Arc<File>>>,
    vhost: PathBuf,
    watcher: Arc<vhost::Watcher>,
    listening: Arc<Mutex<BTreeMap<String, ()>>>,
}

impl Served {
    fn listen(&self, volume: &str) {
        let socket = virtax_vmm::storage::socket(&self.vhost, &VolumeName::from(volume));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).expect("the stand-in listens");
        let file = self.files[volume].clone();
        let size = file.metadata().expect("the disk is there").len();
        let (watcher, volume) = (self.watcher.clone(), volume.to_owned());
        std::thread::spawn(move || {
            while let Ok((stream, _)) = listener.accept() {
                let block = Arc::new(FileBlock {
                    file: file.clone(),
                    size,
                });
                let mapped = Arc::new(vhost::Mapped::default());
                let around = vhost::Around {
                    channel: &vhost::Channel::default(),
                    watcher: &watcher,
                    volume: &volume,
                    mapped: &mapped,
                };
                let _ = vhost::serve(stream, block, [7; vhost::ID_BYTES], 2, around);
            }
        });
    }
}

#[tonic::async_trait]
impl storage_server::Storage for Served {
    async fn attach(
        &self,
        request: Request<AttachRequest>,
    ) -> Result<Response<AttachAnswer>, Status> {
        let volume = request.into_inner().volume;
        if !self.files.contains_key(&volume) {
            return Err(Status::not_found("no such volume"));
        }
        let first = self
            .listening
            .lock()
            .expect("the lock is not poisoned")
            .insert(volume.clone(), ())
            .is_none();
        if first {
            let served = self.clone();
            let named = volume.clone();
            tokio::task::spawn_blocking(move || served.listen(&named))
                .await
                .expect("the try is set up");
        }
        Ok(Response::new(AttachAnswer {
            attached: volume,
            ..Default::default()
        }))
    }

    async fn detach(
        &self,
        request: Request<DetachRequest>,
    ) -> Result<Response<DetachAnswer>, Status> {
        Ok(Response::new(DetachAnswer {
            detached: request.into_inner().volume,
            ..Default::default()
        }))
    }
}

struct Console(Arc<Mutex<String>>);

impl Console {
    fn open() -> (Self, mpsc::UnboundedSender<Vec<u8>>) {
        let (out, mut written) = mpsc::unbounded_channel::<Vec<u8>>();
        let seen = Arc::new(Mutex::new(String::new()));
        let filling = seen.clone();
        tokio::spawn(async move {
            while let Some(bytes) = written.recv().await {
                filling
                    .lock()
                    .expect("the lock is not poisoned")
                    .push_str(&String::from_utf8_lossy(&bytes));
            }
        });
        (Self(seen), out)
    }

    async fn wait(&self, wanted: &str) {
        let until = Instant::now() + Duration::from_secs(60);
        while !self
            .0
            .lock()
            .expect("the lock is not poisoned")
            .contains(wanted)
        {
            if Instant::now() >= until {
                let seen = self.0.lock().expect("the lock is not poisoned").clone();
                let tail: String = seen
                    .chars()
                    .rev()
                    .take(3000)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                panic!("the machine never said {wanted:?}; its console ends with:\n{tail}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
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

/// Sends UDP datagrams out of `tap` to the machine at about `per_second`
/// until `stop` is cancelled.
fn flow(tap: String, per_second: u64, stop: CancellationToken) {
    std::thread::spawn(move || {
        let socket = std::net::UdpSocket::bind("10.99.0.1:0").expect("a socket");
        let name = std::ffi::CString::new(tap).expect("a name");
        // SAFETY: the option value is the device's name and outlives the call.
        unsafe {
            libc::setsockopt(
                std::os::fd::AsRawFd::as_raw_fd(&socket),
                libc::SOL_SOCKET,
                libc::SO_BINDTODEVICE,
                name.as_ptr().cast(),
                libc::socklen_t::try_from(name.as_bytes_with_nul().len()).expect("a length"),
            )
        };
        let every = Duration::from_nanos(1_000_000_000 / per_second.max(1));
        let mut next = Instant::now();
        while !stop.is_cancelled() {
            let _ = socket.send_to(&[0x5a; 1200], ("10.99.0.2", 9));
            next += every;
            if let Some(wait) = next.checked_duration_since(Instant::now()) {
                std::thread::sleep(wait);
            }
        }
    });
}

/// Boots a machine of VIRTAX_TRY_CPUS (2) processors and VIRTAX_TRY_DISKS
/// (1) vhost-user disks, with one net on VIRTAX_TRY_TAP, idle or busy
/// (VIRTAX_TRY_BUSY=1: a writer syncing its disk, every processor spinning,
/// and a flow of datagrams to it), then holds it still and takes its state
/// ROUNDS times, and says what each step took: the median and the largest.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from vhost-user disks: needs root, KVM, VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT; with a net on VIRTAX_TRY_TAP (10.99.0.1/24) where /dev/vhost-net exists"]
async fn what_holding_a_machine_still_and_taking_its_state_costs() {
    virtax_program::logs();
    let cpus = number("VIRTAX_TRY_CPUS", 2);
    let disks = number("VIRTAX_TRY_DISKS", 1).max(1);
    let busy = std::env::var("VIRTAX_TRY_BUSY").is_ok_and(|busy| busy == "1");
    let tap = std::env::var("VIRTAX_TRY_TAP").ok();
    let directory = tempfile::tempdir().expect("a directory");
    let mut files = BTreeMap::new();
    let mut blocks = Vec::new();
    for disk in 0..disks {
        let volume = format!("virtax-try-save-{disk}");
        let path = directory.path().join(format!("{volume}.img"));
        if disk == 0 {
            std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &path).expect("the root is copied");
        } else {
            File::create(&path)
                .and_then(|file| file.set_len(64 << 20))
                .expect("a disk is made");
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("the disk opens");
        files.insert(volume.clone(), Arc::new(file));
        blocks.push(Block {
            name: BlockName::from(format!("disk{disk}").as_str()),
            volume: VolumeName::from(volume.as_str()),
        });
    }
    let vhost = directory.path().join("vhost");
    std::fs::create_dir(&vhost).expect("the try is set up");
    let served = Served {
        files: Arc::new(files),
        vhost,
        watcher: vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).expect("a watcher"),
        listening: Arc::default(),
    };
    let stop = CancellationToken::new();
    let socket = directory.path().join("blocks.sock");
    {
        let (socket, stop) = (socket.clone(), stop.clone());
        let router = Server::builder().add_service(StorageServer::new(served));
        tokio::spawn(async move { virtax_program::serve_unix(router, &socket, stop).await });
    }
    while !socket.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let storage = Storage::new(&socket, tokio::runtime::Handle::current());
    let size = 1u64 << 30;
    let first = blocks.remove(0);
    let cpus8 = u8::try_from(cpus).expect("at most 255 processors");
    let machine = Machine {
        id: MachineId::from("virtax-try-save"),
        cpus: u32::from(cpus8),
        memory: Bytes(size),
        most: Most {
            cpus: u32::from(cpus8),
            memory: Bytes(size),
        },
        boot: Boot {
            by: By::Kernel,
            block: first.name.clone(),
        },
        blocks: Blocks {
            first,
            rest: blocks,
        },
        nets: tap
            .iter()
            .map(|_| Net {
                name: NetName::from("eth0"),
                address: MachineAddress::from("10.99.0.2"),
            })
            .collect(),
    };
    let fittings = Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: COMMAND_LINE.into(),
            initramfs: None,
        },
        taps: tap
            .iter()
            .map(|tap| {
                (
                    NetName::from("eth0"),
                    Tap {
                        tap: TapName::from(tap.clone()),
                        largest: Largest::USUAL,
                    },
                )
            })
            .collect(),
        memory: None,
        files: Default::default(),
        state: None,
        assets: None,
    };
    let backing = Backing::File(Arc::new(memory::plain(size).expect("memory is made")));
    let (console, out) = Console::open();
    let vm = tokio::task::spawn_blocking(move || {
        let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
        Vm::start(
            Setup {
                machine: &machine,
                fittings: &fittings,
                memory: &backing,
                storage: &storage,
                assets: None,
                out,
                endings,
            },
            Beginning::Boot,
        )
    })
    .await
    .expect("the try is set up")
    .expect("the machine boots");
    console.wait(UP).await;
    if busy {
        type_line(&vm, WRITER).await;
        type_line(
            &vm,
            &format!("for i in $(seq {cpus}); do (while :; do :; done) & done"),
        )
        .await;
        if let Some(tap) = &tap {
            flow(tap.clone(), 20_000, stop.clone());
        }
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut all: BTreeMap<String, Vec<u128>> = BTreeMap::new();
    let mut order: Vec<String> = Vec::new();
    for _ in 0..ROUNDS {
        let started = Instant::now();
        vm.pause();
        let (state, steps) = vm.save_timed().expect("the state is taken");
        let encoding = Instant::now();
        let bytes = virtax_vmm::saved::encode(&state);
        let encode = encoding.elapsed().as_micros();
        let total = started.elapsed().as_micros();
        vm.resume().expect("the machine runs on");
        for (step, us) in steps.into_iter().chain([
            (String::from("encode"), encode),
            (String::from("total"), total),
        ]) {
            if !order.contains(&step) {
                order.push(step.clone());
            }
            all.entry(step).or_default().push(us);
        }
        let _ = bytes;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let line: Vec<String> = order
        .iter()
        .map(|step| {
            let mut values = all[step].clone();
            values.sort_unstable();
            format!(
                "{step}={}/{}",
                values[values.len() / 2],
                values[values.len() - 1]
            )
        })
        .collect();
    println!(
        "\nvirtax-try: {cpus} processors, {disks} disks, {} net, {}: median/largest us: {}",
        if tap.is_some() { "one" } else { "no" },
        if busy { "busy" } else { "idle" },
        line.join(" ")
    );
    stop.cancel();
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the try ends");
}
