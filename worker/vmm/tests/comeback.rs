use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, NotRestored, Prepared, Setup, Shape, Vm, memory};

const PATIENCE: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";
const TOLD: &str = "virtax-init: told";

#[cfg(not(target_arch = "aarch64"))]
const GENERATION: &str = "od -An -tx1 -j $((0xd1000)) -N16 /dev/mem | tr -d ' \\n'";
/// On arm64 the generation id's page is kept out of the kernel's memory,
/// which /dev/mem does not read: each new id the guest takes is counted by
/// the line its kernel writes for it.
#[cfg(target_arch = "aarch64")]
const GENERATION: &str = "dmesg | grep -c 'reseeded due to virtual machine fork'";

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

fn seconds(line: &str) -> u64 {
    line.split_whitespace()
        .nth(2)
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or_else(|| panic!("no seconds in {line:?}"))
}

fn host_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the host's clock is after 1970")
        .as_secs()
}

fn start(
    machine: &Machine,
    fittings: &Fittings,
    backing: &Backing,
    storage: &Storage,
    out: virtax_vmm::vm::serial::Output,
    state: Option<&virtax_vmm::proto::saved::State>,
    paused: bool,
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
    match paused {
        true => Vm::start_paused(setup, beginning),
        false => Vm::start(setup, beginning),
    }
    .expect("the machine starts")
}

struct Try {
    _directory: tempfile::TempDir,
    machine: Machine,
    fittings: Fittings,
    storage: Storage,
    backing: Backing,
}

impl Try {
    fn new() -> Self {
        Self::with_arguments("")
    }

    /// A try whose kernel is given `more` on its command line beside what it
    /// always has.
    fn with_arguments(more: &str) -> Self {
        let directory = tempfile::tempdir().expect("a directory is made");
        let disk = directory.path().join("boot.ext4");
        std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &disk).expect("the root is copied");
        let size = 512 << 20;
        let boot = BlockName::from("boot");
        let machine = Machine {
            id: MachineId::from("virtax-try-comeback"),
            cpus: 2,
            memory: Bytes(size),
            most: Most {
                cpus: 2,
                memory: Bytes(size),
            },
            blocks: Blocks {
                first: Block {
                    name: boot.clone(),
                    volume: VolumeName::from("virtax-try-comeback"),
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
            boot: fitting::Boot::Kernel {
                kernel: wanted("VIRTAX_TRY_KERNEL").into(),
                command_line: format!("console=ttyS0 root=/dev/vda rw init=/init panic=-1 {more}"),
                initramfs: None,
            },
            taps: Default::default(),
            memory: None,
            files: [(boot, disk.display().to_string().into())].into(),
            state: None,
            seen: None,
            assets: None,
        };
        let storage = Storage::new(
            &directory.path().join("no-storage.sock"),
            tokio::runtime::Handle::current(),
        );
        let backing = Backing::File(Arc::new(memory::plain(size).expect("memory is made")));
        Self {
            _directory: directory,
            machine,
            fittings,
            storage,
            backing,
        }
    }

    async fn start(
        &self,
        state: Option<virtax_vmm::proto::saved::State>,
        paused: bool,
    ) -> (Vm, Console) {
        self.start_on(self.backing.clone(), state, paused).await
    }

    /// A copy of the machine's memory as it is now: to start a machine from a
    /// point while the one it was taken from runs on in its own memory.
    fn copy_of_memory(&self) -> Backing {
        let Backing::File(file) = &self.backing else {
            panic!("the try's memory is a file")
        };
        let copy = memory::plain(file.metadata().expect("its size").len()).expect("memory is made");
        std::io::copy(&mut &**file, &mut &copy).expect("the memory is copied");
        Backing::File(Arc::new(copy))
    }

    async fn start_on(
        &self,
        backing: Backing,
        state: Option<virtax_vmm::proto::saved::State>,
        paused: bool,
    ) -> (Vm, Console) {
        let (console, out) = Console::open();
        let (machine, fittings, storage) = (
            self.machine.clone(),
            self.fittings.clone(),
            self.storage.clone(),
        );
        let vm = tokio::task::spawn_blocking(move || {
            start(
                &machine,
                &fittings,
                &backing,
                &storage,
                out,
                state.as_ref(),
                paused,
            )
        })
        .await
        .expect("the machine's start is not cancelled");
        (vm, console)
    }
}

impl Try {
    async fn prepare(&self, shape: Shape) -> (Prepared, Console) {
        let (console, out) = Console::open();
        let (machine, fittings, backing, storage) = (
            self.machine.clone(),
            self.fittings.clone(),
            self.backing.clone(),
            self.storage.clone(),
        );
        let prepared = tokio::task::spawn_blocking(move || {
            let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
            Vm::prepare(
                Setup {
                    machine: &machine,
                    fittings: &fittings,
                    memory: &backing,
                    storage: &storage,
                    assets: None,
                    out,
                    endings,
                },
                shape,
            )
        })
        .await
        .expect("the machine's preparing is not cancelled")
        .expect("the machine is prepared");
        (prepared, console)
    }
}

async fn loaded(vm: &Vm, console: &mut Console) {
    console.wait(UP).await;
    let loaded = console
        .run(
            vm,
            "insmod /virtax_guest.ko && cat /sys/kernel/virtax/restored",
            "loaded",
        )
        .await;
    println!("\nvirtax-try: the guest module is loaded: {loaded}");
}

fn saved(vm: &Vm) -> virtax_vmm::proto::saved::State {
    virtax_vmm::saved::decode(&virtax_vmm::saved::encode(
        &vm.save().expect("the machine is saved"),
    ))
    .expect("the state comes back as it was saved")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_carried_on_is_told_and_puts_its_clock_and_randomness_right() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let generation = GENERATION;
    let first = console.run(&vm, generation, "generation").await;
    let before = seconds(&console.run(&vm, "date +%s", "before").await);

    let _ = vm.pause();
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    println!(
        "\nvirtax-try: the machine is saved at {before} and gone; carrying it on in {asleep:?}"
    );
    tokio::time::sleep(asleep).await;

    let host = host_seconds();
    let (vm, mut console) = machine.start(Some(state), false).await;
    let told = console.wait(TOLD).await;
    println!("\nvirtax-try: init was told: {told}");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 5,
        "the clock is not the host's"
    );
    assert!(after >= before + asleep.as_secs(), "the clock did not jump");
    let second = console.run(&vm, generation, "generation").await;
    println!("virtax-try: the generation id was {first} and is {second}");
    assert_ne!(
        first.split_whitespace().nth(2),
        second.split_whitespace().nth(2)
    );
    let restored = console
        .run(&vm, "cat /sys/kernel/virtax/restored", "restored")
        .await;
    assert!(restored.ends_with("1 carried"), "{restored}");
    let logged = console
        .run(
            &vm,
            "dmesg | grep -E 'virtax_guest|virtual machine fork' | tr '\\n' '|'",
            "logged",
        )
        .await;
    println!("virtax-try: the kernel logged {logged}");
    assert!(logged.contains("carried 1: clock set"), "{logged}");
    assert!(
        logged.contains("crng reseeded due to virtual machine fork"),
        "{logged}"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// The NMIs processor 0 of a machine has taken, as its kernel counts them.
#[cfg(not(target_arch = "aarch64"))]
async fn nmis(vm: &Vm, console: &mut Console, mark: &str) -> u64 {
    let line = console
        .run(
            vm,
            "grep NMI: /proc/interrupts | tr -s ' ' | cut -d' ' -f2",
            mark,
        )
        .await;
    line.split_whitespace()
        .last()
        .and_then(|count| count.parse().ok())
        .unwrap_or_else(|| panic!("no count of NMIs in {line:?}"))
}

/// A machine whose first processor was saved with an NMI on its way (one
/// whose delivery the save's exit cut short, which KVM keeps as injected)
/// is restored and told of it once: that NMI is the one its guest module
/// claims, and none more is sent, so it takes one NMI on its arrival and
/// logs none of unknown reason.
#[cfg(not(target_arch = "aarch64"))]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_saved_with_an_nmi_on_its_way_is_told_once_on_its_arrival() {
    /// Where KVM's kvm_vcpu_events keeps `nmi.injected` and `nmi.masked`.
    const NMI_INJECTED: usize = 12;
    const NMI_MASKED: usize = 14;
    virtax_program::logs();
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = nmis(&vm, &mut console, "before").await;
    let shape = vm.shape();
    let _ = vm.pause();
    let mut state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    let events = &mut state.processors[0].events;
    events[NMI_INJECTED] = 1;
    events[NMI_MASKED] = 0;

    let (prepared, mut console) = machine.prepare(shape).await;
    let vm = tokio::task::spawn_blocking(move || prepared.restore(&state, false).ok())
        .await
        .unwrap()
        .expect("the machine is restored");
    let after = nmis(&vm, &mut console, "after").await;
    let logged = dmesg(&vm, &mut console).await;
    println!("virtax-try: processor 0 took {before} NMIs before, {after} after its arrival");
    assert_eq!(after, before + 1, "one NMI on the arrival, not two");
    assert!(!logged.contains("unknown reason"), "{logged}");
    assert!(
        logged.contains("resumed 1"),
        "the module was told: {logged}"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

async fn dmesg(vm: &Vm, console: &mut Console) -> String {
    let logged = console
        .run(
            vm,
            "dmesg | grep -E 'virtax_guest|virtual machine fork|NMI' | tr '\\n' '|'",
            "logged",
        )
        .await;
    println!("virtax-try: the kernel logged {logged}");
    logged
}

fn told(console: &Console) -> usize {
    console
        .seen
        .lock()
        .expect("the lock is not poisoned")
        .matches(TOLD)
        .count()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_resumed_after_a_pause_has_the_host_s_clock_and_nothing_more() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let generation = GENERATION;
    let first = console.run(&vm, generation, "generation").await;
    let before = seconds(&console.run(&vm, "date +%s", "before").await);

    let _ = vm.pause();
    println!("\nvirtax-try: paused at {before}; resuming in {asleep:?}");
    tokio::time::sleep(asleep).await;
    let host = host_seconds();
    vm.resume().expect("the machine resumes");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 2,
        "the clock is not the host's"
    );
    let second = console.run(&vm, generation, "generation").await;
    assert_eq!(
        first.split_whitespace().nth(2),
        second.split_whitespace().nth(2),
        "a resume changed the generation"
    );
    let restored = console
        .run(&vm, "cat /sys/kernel/virtax/restored", "restored")
        .await;
    assert!(restored.ends_with("0 booted"), "{restored}");
    let logged = dmesg(&vm, &mut console).await;
    assert!(logged.contains("resumed 1: clock set"), "{logged}");
    assert!(!logged.contains("random bytes given"), "{logged}");
    assert!(!logged.contains("virtual machine fork"), "{logged}");
    assert!(
        !logged.contains("NMI received for unknown reason"),
        "{logged}"
    );
    assert_eq!(told(&console), 0, "init was told of a resume");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_carried_on_paused_and_resumed_is_told_once_with_the_host_s_clock() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = seconds(&console.run(&vm, "date +%s", "before").await);
    let _ = vm.pause();
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let (vm, mut console) = machine.start(Some(state), true).await;
    println!("\nvirtax-try: carried on paused at {before}; resuming in {asleep:?}");
    tokio::time::sleep(asleep).await;
    let host = host_seconds();
    vm.resume().expect("the machine resumes");
    let told_line = console.wait(TOLD).await;
    println!("\nvirtax-try: init was told: {told_line}");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 2,
        "the clock is not the host's"
    );
    let logged = dmesg(&vm, &mut console).await;
    assert!(logged.contains("carried 1: clock set"), "{logged}");
    assert!(!logged.contains("resumed 1:"), "{logged}");
    assert!(
        !logged.contains("NMI received for unknown reason"),
        "{logged}"
    );
    assert_eq!(told(&console), 1, "init was told other than once");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_prepared_and_restored_runs_on_with_the_host_s_clock_and_is_told_as_a_resume() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = seconds(&console.run(&vm, "date +%s", "before").await);
    let shape = vm.shape();
    let _ = vm.pause();
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let mut other = shape.clone();
    other.reporting = !other.reporting;
    let (wrong, _) = machine.prepare(other.clone()).await;
    let refused = {
        let state = state.clone();
        tokio::task::spawn_blocking(move || wrong.restore(&state, false).err())
            .await
            .unwrap()
    };
    assert!(
        matches!(&refused, Some(NotRestored::NotAsBuilt(prepared)) if *prepared == other),
        "a state of a machine built otherwise is not restored"
    );

    let (prepared, mut console) = machine.prepare(shape).await;
    println!("\nvirtax-try: prepared at {before}; restoring in {asleep:?}");
    tokio::time::sleep(asleep).await;
    let host = host_seconds();
    let started = std::time::Instant::now();
    let vm = tokio::task::spawn_blocking(move || prepared.restore(&state, false).ok())
        .await
        .unwrap()
        .expect("the machine is restored");
    let took = started.elapsed();
    println!("virtax-try: the machine was restored in {took:?}");
    let after = seconds(&console.run(&vm, "date +%s", "after").await);
    println!("virtax-try: the clock was {before} before, {after} after, the host's {host}");
    assert!(
        after >= host && after <= host + 2,
        "the clock is not the host's"
    );
    let logged = dmesg(&vm, &mut console).await;
    assert!(logged.contains("resumed 1: clock set"), "{logged}");
    assert!(!logged.contains("carried"), "{logged}");
    assert_eq!(told(&console), 0, "init was told of a restore");
    assert!(took < Duration::from_millis(50), "restoring took {took:?}");
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_throttled_machine_runs_a_share_of_the_time_and_its_clock_keeps_time() {
    virtax_program::logs();
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let busy = "i=0; end=$(( $(date +%s) + 3 )); while [ $(date +%s) -lt $end ]; do i=$((i + 1)); done; echo $i";
    let count = |line: String| -> u64 {
        line.split_whitespace()
            .nth(2)
            .and_then(|count| count.parse().ok())
            .unwrap_or_else(|| panic!("no count in {line:?}"))
    };
    let free = count(console.run(&vm, busy, "free").await);
    vm.throttle(0.25);
    let before = host_seconds();
    let throttled = count(console.run(&vm, busy, "throttled").await);
    let after = host_seconds();
    vm.throttle(1.0);
    let again = count(console.run(&vm, busy, "again").await);
    println!(
        "virtax-try: busy turns in 3 s: {free} free, {throttled} at a quarter, {again} free again; the throttled run took {} s of the host's",
        after - before
    );
    assert!(
        throttled * 2 < free,
        "a quarter share ran {throttled} turns against {free} free"
    );
    assert!(
        again * 3 > free * 2,
        "free again ran {again} turns against {free}"
    );
    assert!(
        after - before <= 5,
        "the guest's 3 seconds took {} of the host's: its clock kept time",
        after - before
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// What a machine counts for itself leaves a pause out, and our part inside
/// puts its hour right at the resume: after a pause of VIRTAX_TRY_ASLEEP,
/// the time since it booted has moved by less than a second, and its hour is
/// the host's.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_pause_is_left_out_of_what_the_machine_counts_and_its_hour_is_put_right() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let uptime = |line: &str| -> f64 {
        line.split_whitespace()
            .nth(2)
            .and_then(|seconds| seconds.parse().ok())
            .unwrap_or_else(|| panic!("no uptime in {line:?}"))
    };
    let before = uptime(
        &console
            .run(&vm, "cut -d' ' -f1 /proc/uptime", "before")
            .await,
    );
    let _ = vm.pause();
    tokio::time::sleep(asleep).await;
    vm.resume().expect("the machine resumes");
    let after = uptime(
        &console
            .run(&vm, "cut -d' ' -f1 /proc/uptime", "after")
            .await,
    );
    let host = host_seconds();
    let hour = seconds(&console.run(&vm, "date +%s", "hour").await);
    println!(
        "virtax-try: paused {asleep:?}: the time since boot went from {before} to {after}; the clock says {hour}, the host {host}"
    );
    assert!(
        after - before < 1.0,
        "the pause is counted in the time since the machine booted"
    );
    assert!(
        hour >= host && hour <= host + 2,
        "the clock is not the host's"
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

fn uptime(line: &str) -> f64 {
    line.split_whitespace()
        .nth(2)
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or_else(|| panic!("no uptime in {line:?}"))
}

/// The time since the machine booted, and its hour against the host's.
async fn counted(vm: &Vm, console: &mut Console, mark: &str) -> (f64, u64, u64) {
    let since = uptime(&console.run(vm, "cut -d' ' -f1 /proc/uptime", mark).await);
    let host = host_seconds();
    let hour = seconds(&console.run(vm, "date +%s", &format!("{mark}-hour")).await);
    (since, hour, host)
}

fn left_out(what: &str, before: f64, (after, hour, host): (f64, u64, u64)) {
    println!(
        "virtax-try: {what}: the time since boot went from {before} to {after}; the clock says {hour}, the host {host}"
    );
    assert!(
        after - before < 2.0,
        "{what}: the pause is counted in the time since the machine booted"
    );
    assert!(
        hour >= host && hour <= host + 2,
        "{what}: the clock is not the host's"
    );
}

/// A machine paused a while and then hibernated carries its clocks as they
/// were at the pause: woken, the time since it booted has moved by what it
/// ran, not by the pause, and its hour is the host's.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_pause_before_a_hibernation_is_left_out_of_what_the_woken_machine_counts() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = uptime(
        &console
            .run(&vm, "cut -d' ' -f1 /proc/uptime", "before")
            .await,
    );
    let _ = vm.pause();
    tokio::time::sleep(asleep).await;
    let state = saved(&vm);
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    let (vm, mut console) = machine.start(Some(state), false).await;
    console.wait(TOLD).await;
    left_out(
        "paused, hibernated and woken",
        before,
        counted(&vm, &mut console, "woken").await,
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// A machine paused a while and then captured carries its clocks as they
/// were at the pause into the point: resumed, it counts no pause, and nor
/// does a machine started from the point.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_pause_before_a_capture_is_left_out_of_the_point_and_of_the_machine_resumed() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let before = uptime(
        &console
            .run(&vm, "cut -d' ' -f1 /proc/uptime", "before")
            .await,
    );
    let _ = vm.pause();
    tokio::time::sleep(asleep).await;
    let state = saved(&vm);
    let point = machine.copy_of_memory();
    vm.resume().expect("the machine resumes");
    left_out(
        "paused, captured and resumed",
        before,
        counted(&vm, &mut console, "resumed").await,
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    let (vm, mut console) = machine.start_on(point, Some(state), false).await;
    console.wait(TOLD).await;
    left_out(
        "started from the point",
        before,
        counted(&vm, &mut console, "started").await,
    );
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
}

/// A machine paused, captured and then resumed some time after the capture
/// counts none of the pause, whether its kernel keeps time by kvm-clock or by
/// the TSC (on x86-64; arm64's by its counter): the clocks put back at the capture are put back again at the
/// resume, with the TSC and kvm-clock agreeing, so that the guest's
/// clocksource watchdog finds nothing to say.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_captured_while_paused_and_resumed_later_counts_none_of_the_pause() {
    virtax_program::logs();
    let asleep = Duration::from_secs(wanted("VIRTAX_TRY_ASLEEP").parse().unwrap());
    if cfg!(target_arch = "x86_64") {
        // Its kernel's own choice first: kvm-clock, or the TSC where the TSC
        // it is shown is invariant, which ranks above kvm-clock then. Then
        // the other, asked for.
        let chosen = paused_and_resumed(asleep, "", None).await;
        assert!(
            ["kvm-clock", "tsc"].contains(&chosen.as_str()),
            "the machine keeps time by {chosen:?}"
        );
        let other = if chosen == "tsc" { "kvm-clock" } else { "tsc" };
        paused_and_resumed(asleep, &format!("clocksource={other}"), Some(other)).await;
    } else {
        paused_and_resumed(asleep, "", Some("arch_sys_counter")).await;
    }
}

/// A machine started with the kernel's arguments `more`, keeping time by
/// `wanted` where it is named, else by its kernel's own choice, paused,
/// captured and resumed `asleep` later, counting none of it, and its
/// clocksource watchdog saying nothing: the clocksource it kept time by.
async fn paused_and_resumed(asleep: Duration, more: &str, wanted: Option<&str>) -> String {
    let machine = Try::with_arguments(more);
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let current = console
        .run(
            &vm,
            "cat /sys/devices/system/clocksource/clocksource0/current_clocksource",
            &format!("{}-source", wanted.unwrap_or("default")),
        )
        .await;
    let current = current
        .split_whitespace()
        .last()
        .unwrap_or_default()
        .to_owned();
    if let Some(wanted) = wanted {
        assert_eq!(current, wanted, "the machine keeps time by {current:?}");
    }
    let source = current.as_str();
    let before = uptime(
        &console
            .run(
                &vm,
                "cut -d' ' -f1 /proc/uptime",
                &format!("{source}-before"),
            )
            .await,
    );
    let logged = console
        .run(&vm, "dmesg | wc -l", &format!("{source}-logged"))
        .await;
    let logged: usize = logged
        .split_whitespace()
        .nth(2)
        .and_then(|lines| lines.parse().ok())
        .unwrap_or_else(|| panic!("no count in {logged:?}"));
    let _ = vm.pause();
    tokio::time::sleep(asleep).await;
    let _state = saved(&vm);
    tokio::time::sleep(asleep).await;
    vm.resume().expect("the machine resumes");
    left_out(
        &format!("on {source}, paused, captured and resumed {asleep:?} later"),
        before,
        counted(&vm, &mut console, &format!("{source}-resumed")).await,
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    let said = console
        .run(
            &vm,
            &format!(
                "dmesg | tail -n +{} | grep -iE 'clocksource|tsc|unstable|skew|sched_clock' | tr '\\n' '|'",
                logged + 1
            ),
            &format!("{source}-watchdog"),
        )
        .await;
    let said = said.splitn(3, ' ').nth(2).unwrap_or_default();
    println!("virtax-try: on {source}, the kernel said after the pause: {said:?}");
    assert!(
        said.is_empty(),
        "on {source}, the guest saw its clocks disagree after the pause: {said}"
    );
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the machine is let go of");
    current
}

/// What each drawer in a machine drew first after its generation id changed,
/// by processor and by the draw's place in its own count: as `/draw` writes
/// them when it is asked.
async fn first_draws(
    vm: &Vm,
    console: &mut Console,
    processors: usize,
) -> std::collections::BTreeMap<(usize, u64), u64> {
    type_line(vm, "kill -USR1 $(pidof draw)").await;
    for _ in 0..processors {
        console.wait("virtax-draw-end").await;
    }
    let seen = console
        .seen
        .lock()
        .expect("the lock is not poisoned")
        .clone();
    seen.lines()
        .filter_map(|line| {
            let mut words = line.trim().strip_prefix("virtax-draw ")?.split_whitespace();
            let processor = words.next()?.parse().ok()?;
            let count = words.next()?.parse().ok()?;
            let value = u64::from_str_radix(words.next()?, 16).ok()?;
            Some(((processor, count), value))
        })
        .collect()
}

/// Two machines carried on from one point never draw the same random
/// number, not even the first one: a program drawing on every processor all
/// along draws, in each machine, numbers no other machine from that point
/// draws. Every copy's first draws after its generation id changed are
/// compared with every other copy's. Also says how long each start took.
///
/// Its draws begin after the generation id changed, so it leaves out the two
/// draws the guest's spec leaves open: one under way when the point was
/// taken, and the kernel's own on the first processor before it gives way.
///
/// Before the first processor ran alone: 70,294 numbers drawn twice in 24
/// copies on x86-64 (a nested KVM), 43,840 on arm64 (bare metal), every one
/// of the first 256 on processor 1 the same in every pair. Since: none, on
/// both. The first ran alone, until its guest rang, 5.4 ms at the median and
/// 13.5 ms at most of 34 starts on that x86-64, 1.57 ms and 1.71 ms of 44 on
/// arm64; the 20 ms bound let none of the 78 go on unrung.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn machines_carried_on_from_one_point_never_draw_the_same_number_first() {
    virtax_program::logs();
    let copies: usize = std::env::var("VIRTAX_TRY_COPIES")
        .ok()
        .and_then(|copies| copies.parse().ok())
        .unwrap_or(24);
    let machine = Try::new();
    let processors = usize::try_from(machine.machine.cpus).expect("a count");
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    type_line(
        &vm,
        &format!("for p in $(seq 0 {}); do /draw $p & done", processors - 1),
    )
    .await;
    console
        .run(&vm, "sleep 1; pidof draw | wc -w", "drawing")
        .await;
    let _ = vm.pause();
    let state = saved(&vm);
    let point = machine.copy_of_memory();
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();

    let mut drawn: Vec<std::collections::BTreeMap<(usize, u64), u64>> = Vec::new();
    let mut took = Vec::new();
    for copy in 0..copies {
        let Backing::File(file) = &point else {
            panic!("the point's memory is a file")
        };
        let memory =
            memory::plain(file.metadata().expect("its size").len()).expect("memory is made");
        let mut from = &**file;
        std::io::Seek::seek(&mut from, std::io::SeekFrom::Start(0)).expect("the point's start");
        std::io::copy(&mut from, &mut &memory).expect("the memory is copied");
        let began = Instant::now();
        let (vm, mut console) = machine
            .start_on(Backing::File(Arc::new(memory)), Some(state.clone()), false)
            .await;
        took.push(began.elapsed());
        console.wait(TOLD).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let first = first_draws(&vm, &mut console, processors).await;
        println!(
            "\nvirtax-try: copy {copy} started in {:?} and drew {} numbers after its generation changed",
            took[copy],
            first.len()
        );
        assert!(
            !first.is_empty(),
            "copy {copy} drew nothing after its generation changed"
        );
        drawn.push(first);
        tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    }
    let mut same = Vec::new();
    for (one, ones) in drawn.iter().enumerate() {
        let values: std::collections::BTreeSet<u64> = ones.values().copied().collect();
        for (other, others) in drawn.iter().enumerate().skip(one + 1) {
            for ((processor, count), value) in others {
                if values.contains(value) {
                    same.push(format!("copies {one} and {other}: {value:#018x} (processor {processor}, draw {count})"));
                }
            }
        }
    }
    let mean = took.iter().sum::<Duration>() / u32::try_from(took.len()).unwrap();
    println!(
        "virtax-try: {copies} copies started in {mean:?} on average ({:?} at least, {:?} at most); {} numbers drawn twice",
        took.iter().min().unwrap(),
        took.iter().max().unwrap(),
        same.len()
    );
    assert!(same.is_empty(), "drawn by two copies: {}", same.join("; "));
}

/// How long a machine carried on from a point takes, from its start until
/// its init is told: what a wake costs, said for the copies it starts.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine with the guest module: needs root, KVM and VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_ASLEEP"]
async fn a_machine_carried_on_from_a_point_is_told_soon_after_it_starts() {
    virtax_program::logs();
    let copies: usize = std::env::var("VIRTAX_TRY_COPIES")
        .ok()
        .and_then(|copies| copies.parse().ok())
        .unwrap_or(10);
    let machine = Try::new();
    let (vm, mut console) = machine.start(None, false).await;
    loaded(&vm, &mut console).await;
    let _ = vm.pause();
    let state = saved(&vm);
    let point = machine.copy_of_memory();
    tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    let mut took = Vec::new();
    for copy in 0..copies {
        let Backing::File(file) = &point else {
            panic!("the point's memory is a file")
        };
        let memory =
            memory::plain(file.metadata().expect("its size").len()).expect("memory is made");
        let mut from = &**file;
        std::io::Seek::seek(&mut from, std::io::SeekFrom::Start(0)).expect("the point's start");
        std::io::copy(&mut from, &mut &memory).expect("the memory is copied");
        let began = Instant::now();
        let (vm, mut console) = machine
            .start_on(Backing::File(Arc::new(memory)), Some(state.clone()), false)
            .await;
        console.wait(TOLD).await;
        took.push(began.elapsed());
        println!(
            "\nvirtax-try: copy {copy} was told {:?} after its start",
            took[copy]
        );
        tokio::task::spawn_blocking(move || drop(vm)).await.unwrap();
    }
    took.sort();
    println!(
        "virtax-try: {copies} copies told {:?} after their start at the median ({:?} at least, {:?} at most)",
        took[took.len() / 2],
        took[0],
        took[took.len() - 1]
    );
}
