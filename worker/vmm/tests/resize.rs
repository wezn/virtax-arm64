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
    out: virtax_vmm::vm::serial::Output,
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
const SIZE: &str =
    "echo $(nproc) $(free -m | awk '/Mem:/ {print $2}') $(cat /sys/devices/system/cpu/online)";

/// Whether this test changes processors too. On arm64 a machine gives a
/// processor up only through the guest module, which knows the processors it
/// is given (no ACPI eject there): processors are resized_inside's, run with
/// virtax's init and the module; here the machine keeps the 1 it starts with.
const PROCESSORS: bool = cfg!(target_arch = "x86_64");

/// The processors the machine has after a resize to `cpus`.
fn processors(cpus: u8) -> u8 {
    if PROCESSORS { cpus } else { 1 }
}

async fn resize(vm: &Arc<Vm>, cpus: u8, size: u64) -> Duration {
    let asked = Instant::now();
    let vm = vm.clone();
    tokio::task::spawn_blocking(move || {
        vm.resize_memory(size).expect("the memory changes");
        if PROCESSORS {
            vm.resize_processors(cpus).expect("the processors change");
        }
    })
    .await
    .expect("the resize ends");
    asked.elapsed()
}

/// What the machine itself says of its size: processors running, MiB of
/// memory and the list of processors online.
#[derive(Debug, PartialEq)]
struct Said {
    processors: u8,
    mib: u64,
    online: String,
}

async fn said(console: &mut Console, vm: &Vm) -> Said {
    let line = console.run(vm, SIZE, "size").await;
    let words: Vec<&str> = line
        .trim_start_matches("virtax-try: size-42")
        .split_whitespace()
        .collect();
    let [processors, mib, online] = words[..] else {
        panic!("the machine said {line:?}");
    };
    Said {
        processors: processors.parse().expect("a count of processors"),
        mib: mib.parse().expect("MiB"),
        online: online.to_owned(),
    }
}

fn online(processors: u8) -> String {
    match processors {
        1 => "0".to_owned(),
        processors => format!("0-{}", processors - 1),
    }
}

/// The machine's memory as the kernel counts it: what the vmm gives it, less
/// at most 128 MiB the kernel keeps for itself.
fn fits(mib: u64, memory: u64) -> bool {
    mib <= memory >> 20 && mib + 128 >= memory >> 20
}

/// Waits up to 20 s for the machine to say it has `cpus` processors online
/// and `memory`, and asserts that it does and that the vmm says the same.
async fn show(
    console: &mut Console,
    vm: &Arc<Vm>,
    held: &std::fs::File,
    when: &str,
    cpus: u8,
    memory: u64,
) {
    let cpus = processors(cpus);
    let size = vm.size();
    assert_eq!(
        (size.cpus, size.memory),
        (u32::from(cpus), memory),
        "{when}: the vmm's processors and memory"
    );
    let started = Instant::now();
    let seen = loop {
        let seen = said(console, vm).await;
        let there =
            seen.processors == cpus && seen.online == online(cpus) && fits(seen.mib, memory);
        if there || started.elapsed() > Duration::from_secs(20) {
            break seen;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let blocks = console
        .run(
            vm,
            "echo $(cat /sys/devices/system/memory/memory*/online | grep -c 1) memory blocks online",
            "blocks",
        )
        .await;
    let allocated = std::os::unix::fs::MetadataExt::blocks(
        &held.metadata().expect("the memory's file has metadata"),
    ) * 512;
    println!(
        "\nvirtax-try: {when}: the vmm has {} processors and {} MiB; the machine says {} processors ({} online) and {} MiB; {blocks}; the host holds {} MiB for its memory",
        size.cpus,
        size.memory >> 20,
        seen.processors,
        seen.online,
        seen.mib,
        allocated >> 20
    );
    assert_eq!(
        (seen.processors, seen.online.as_str()),
        (cpus, online(cpus).as_str()),
        "{when}: the processors the machine has online"
    );
    assert!(
        fits(seen.mib, memory),
        "{when}: the machine says {} MiB, given {} MiB",
        seen.mib,
        memory >> 20
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT"]
async fn a_running_machine_grows_and_shrinks_and_carries_on_at_its_size() {
    virtax_program::logs();
    if !PROCESSORS {
        println!(
            "virtax-try: memory alone is resized here: an arm64 machine's processors are resized_inside's (init and the guest module)"
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let boot = BlockName::from("boot");
    let mut machine = Machine {
        id: MachineId::from("virtax-inside-resize"),
        cpus: 1,
        memory: Bytes(GIB),
        most: Most {
            cpus: 4,
            memory: Bytes(4 * GIB),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-resize"),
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
        taps: [].into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let held = Arc::new(memory::plain(4 * GIB).unwrap());
    let backing = Backing::File(held.clone());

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
    let vm = Arc::new(vm);
    console.wait(UP).await;
    show(&mut console, &vm, &held, "booted at 1 and 1 GiB", 1, GIB).await;

    let took = resize(&vm, 2, 2 * GIB).await;
    println!("virtax-try: growing to 2 and 2 GiB took {took:?}");
    show(&mut console, &vm, &held, "grown", 2, 2 * GIB).await;
    let filled = console
        .run(
            &vm,
            "mount -t tmpfs -o size=1800m tmpfs /mnt && dd if=/dev/zero of=/mnt/fill bs=1M count=1700 2>&1 | tail -1 && rm /mnt/fill && umount /mnt",
            "filled",
        )
        .await;
    println!("virtax-try: the machine wrote and let go of 1700 MiB: {filled}");
    show(&mut console, &vm, &held, "grown and used", 2, 2 * GIB).await;

    let took = resize(&vm, 1, GIB).await;
    println!("virtax-try: shrinking to 1 and 1 GiB took {took:?}");
    show(&mut console, &vm, &held, "shrunk", 1, GIB).await;

    let took = resize(&vm, 3, 3 * GIB).await;
    println!("virtax-try: growing to 3 and 3 GiB took {took:?}");
    show(&mut console, &vm, &held, "grown again", 3, 3 * GIB).await;

    let _ = vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .unwrap();
    let size = vm.size();
    drop(console);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    machine.cpus = size.cpus;
    machine.memory = Bytes(size.memory);
    machine.most = Most {
        cpus: 8,
        memory: Bytes(8 * GIB),
    };
    let (mut console, out) = Console::open();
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
    let vm = Arc::new(vm);
    let reach = vm.reach();
    println!(
        "virtax-try: carried on with most 8 and 8 GiB named, the machine reaches {} processors and {} MiB, as its state allows",
        reach.cpus,
        reach.memory >> 20
    );
    assert_eq!((reach.cpus, reach.memory), (4, 4 * GIB));
    show(&mut console, &vm, &held, "carried on", 3, 3 * GIB).await;

    let took = resize(&vm, 1, GIB).await;
    println!("virtax-try: after carrying on, shrinking to 1 and 1 GiB took {took:?}");
    show(&mut console, &vm, &held, "shrunk after carrying on", 1, GIB).await;
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// Longer than a guest's virtio-mem driver waits before it tries again an
/// unplug that failed (50 s at the shortest): what it would take after the
/// answer, it has tried to take by then.
const AFTER_A_RETRY: Duration = Duration::from_secs(70);

/// How much memory the machine's kernel says is available, in MiB.
async fn available(console: &mut Console, vm: &Vm, mark: &str) -> u64 {
    let line = console
        .run(
            vm,
            "awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo",
            mark,
        )
        .await;
    line.rsplit(' ')
        .next()
        .and_then(|mib| mib.parse().ok())
        .unwrap_or_else(|| panic!("the machine said {line:?}"))
}

/// A shrink the machine's guest cannot follow, as it holds what it would give
/// up, is answered with what the machine has, and the guest is pressed for no
/// more after the answer: memory it frees later stays its own. So it is too
/// once carried on from a state saved while the shrink was still asked: the
/// state is never asked for less than it has.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT"]
async fn a_shrink_its_guest_cannot_follow_takes_nothing_after_the_answer_nor_once_carried_on() {
    virtax_program::logs();
    let mib = 1u64 << 20;
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let boot = BlockName::from("boot");
    let machine = Machine {
        id: MachineId::from("virtax-inside-kept"),
        cpus: 1,
        memory: Bytes(512 * mib),
        most: Most {
            cpus: 1,
            memory: Bytes(2 * GIB),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-kept"),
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
            command_line:
                "console=ttyS0 root=/dev/vda rw init=/init panic=-1 memhp_default_state=online_movable"
                    .into(),
            initramfs: None,
        },
        taps: [].into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let held = Arc::new(memory::plain(2 * GIB).unwrap());
    let backing = Backing::File(held.clone());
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
    let vm = Arc::new(vm);
    console.wait(UP).await;
    resize(&vm, 1, 2 * GIB).await;
    assert_eq!(vm.size().memory, 2 * GIB, "grown");
    let filled = console
        .run(
            &vm,
            "mount -t tmpfs -o size=1800m tmpfs /mnt && dd if=/dev/zero of=/mnt/kept bs=1M count=800 2>&1 | tail -1 && dd if=/dev/zero of=/mnt/first bs=1M count=300 2>&1 | tail -1 && dd if=/dev/zero of=/mnt/then bs=1M count=300 2>&1 | tail -1",
            "filled",
        )
        .await;
    println!("virtax-try: the machine holds 1400 MiB: {filled}");

    let shrinking = {
        let vm = vm.clone();
        tokio::spawn(async move { resize(&vm, 1, 512 * mib).await })
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    // Saved while the shrink is still asked and the guest's driver still
    // works at it, as any build saves a machine hibernated or captured then.
    let _ = vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .unwrap();
    let saved_with = state
        .devices
        .iter()
        .filter_map(|device| device.plugged.as_ref())
        .map(|plugged| plugged.requested)
        .collect::<Vec<_>>();
    assert_eq!(saved_with, [0], "the state keeps the shrink's ask");
    shrinking.await.expect("the shrink ends");
    drop(console);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let (mut console, out) = Console::open();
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
    let vm = Arc::new(vm);
    let carried = vm.size().memory;
    assert!(
        carried > 512 * mib,
        "carried on at what its state has: {carried}"
    );
    console.run(&vm, "rm /mnt/then", "freed").await;
    tokio::time::sleep(AFTER_A_RETRY).await;
    let free = available(&mut console, &vm, "carried").await;
    println!(
        "virtax-try: carried on, 300 MiB freed; 70 s later the vmm has {} MiB and the machine {free} MiB available",
        vm.size().memory >> 20
    );
    assert_eq!(
        vm.size().memory,
        carried,
        "the state is not asked for less than it has"
    );
    assert!(
        free >= 250,
        "what it freed is its own: {free} MiB available"
    );

    let took = resize(&vm, 1, 512 * mib).await;
    let has = vm.size().memory;
    println!(
        "virtax-try: shrinking to 512 MiB answered after {took:?} with {} MiB",
        has >> 20
    );
    assert!(has > 512 * mib, "its guest keeps what it holds: {has}");
    console.run(&vm, "rm /mnt/first", "freed-again").await;
    tokio::time::sleep(AFTER_A_RETRY).await;
    let free = available(&mut console, &vm, "after").await;
    println!(
        "virtax-try: 300 MiB freed after the answer; 70 s later the vmm has {} MiB and the machine {free} MiB available",
        vm.size().memory >> 20
    );
    assert_eq!(vm.size().memory, has, "nothing is taken after the answer");
    assert!(
        free >= 250,
        "what it freed is its own: {free} MiB available"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// A machine carried on with a disk plugged into it while it ran (as a
/// hibernated machine woken, or a move): its memory and processors still grow.
/// The carrying vmm makes its devices in the machine's order, the plugged disk
/// among its blocks, so the memory device is made in another slot than the one
/// the machine knows it in: it must be told of its new size where it is.
#[cfg(target_arch = "x86_64")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT"]
async fn a_machine_carried_on_with_a_plugged_disk_still_grows() {
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let late = directory.path().join("late.img");
    std::fs::write(&late, vec![7u8; 1 << 20]).unwrap();
    let boot = BlockName::from("boot");
    let mut machine = Machine {
        id: MachineId::from("virtax-inside-resize-plugged"),
        cpus: 1,
        memory: Bytes(GIB),
        most: Most {
            cpus: 2,
            memory: Bytes(2 * GIB),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-inside-resize-plugged"),
            },
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: boot.clone(),
        },
        nets: Vec::new(),
    };
    let mut fittings = Fittings {
        seen: None,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: "console=ttyS0 root=/dev/vda rw init=/init panic=-1".into(),
            initramfs: None,
        },
        taps: [].into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
        interrupt_controller: fitting::InterruptController::GicV3,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let held = Arc::new(memory::plain(2 * GIB).unwrap());
    let backing = Backing::File(held.clone());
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
    let late_block = Block {
        name: BlockName::from("late"),
        volume: VolumeName::from("late"),
    };
    {
        let (block, late, storage) = (late_block.clone(), late.clone(), storage.clone());
        let vm = &vm;
        tokio::task::block_in_place(|| vm.plug_block(&block, Some(&late.into()), &storage))
            .expect("the disk is plugged");
    }
    let _ = vm.pause();
    let state = virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .unwrap();
    drop(console);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    machine.blocks.rest.push(late_block);
    fittings
        .files
        .insert(BlockName::from("late"), late.display().to_string().into());
    let (mut console, out) = Console::open();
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
    let vm = Arc::new(vm);
    let took = resize(&vm, 2, 2 * GIB).await;
    println!("virtax-try: carried on with a plugged disk, growing to 2 and 2 GiB took {took:?}");
    show(
        &mut console,
        &vm,
        &held,
        "carried on with a plugged disk, grown",
        2,
        2 * GIB,
    )
    .await;
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// A machine with no memory it can give back (made with no room to grow:
/// its most is its size) keeps all it has of a shrink, and answers so: its
/// size is what it was, and the guest keeps all of it. It has none to grow
/// into.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine: needs KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT"]
async fn a_machine_with_no_memory_it_can_give_back_keeps_all_of_a_shrink() {
    virtax_program::logs();
    let mib = 1u64 << 20;
    let directory = tempfile::tempdir().unwrap();
    let disk = directory.path().join("boot.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).unwrap();
    let boot = BlockName::from("boot");
    let machine = Machine {
        id: MachineId::from("virtax-no-room"),
        cpus: 1,
        memory: Bytes(512 * mib),
        most: Most {
            cpus: 1,
            memory: Bytes(512 * mib),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-no-room"),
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
            command_line:
                "console=ttyS0 root=/dev/vda rw init=/init panic=-1 memhp_default_state=online_movable"
                    .into(),
            initramfs: None,
        },
        taps: [].into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        assets: None,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let held = Arc::new(memory::plain(512 * mib).unwrap());
    let backing = Backing::File(held.clone());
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
    let vm = Arc::new(vm);
    console.wait(UP).await;
    let before = said(&mut console, &vm).await;
    let shrunk = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.resize_memory(256 * mib))
            .await
            .unwrap()
    };
    assert!(shrunk.is_ok(), "a shrink is answered: {shrunk:?}");
    assert_eq!(vm.size().memory, 512 * mib, "it keeps all it has");
    assert_eq!(
        said(&mut console, &vm).await,
        before,
        "its guest keeps all of it"
    );
    let grown = {
        let vm = vm.clone();
        tokio::task::spawn_blocking(move || vm.resize_memory(1024 * mib))
            .await
            .unwrap()
    };
    assert!(
        matches!(grown, Err(virtax_vmm::vm::Unresizable::NoRoom)),
        "it has none to grow into: {grown:?}"
    );
    drop(console);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}
