#[cfg(target_arch = "aarch64")]
mod affinity;
pub mod arch;
pub mod bus;
pub mod comeback;
pub mod hotplug;
pub mod interrupts;
pub mod memory;
pub mod pci;
pub mod processors;
pub mod refill;
pub mod serial;
pub mod vcpu;
pub mod virtio;

use std::fs::OpenOptions;
use std::sync::{Arc, Mutex};

use anyhow::Context;
use kvm_ioctls::{Kvm, VmFd};
use tokio::sync::mpsc::UnboundedSender;
use virtax_machine::{Block, HostFile, Machine, Net};
use vm_memory::GuestMemoryBackend;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use crate::assets::Mapping;
use crate::fitting::{Fittings, Tap};
use crate::proto::saved;
use crate::storage::Storage;
use bus::{Bus, lock};
use hotplug::{Ejected, Hotplug};
use interrupts::Routes;
pub use memory::Backing;
use processors::{Presence, Removed};
use vcpu::{Buses, Gate, Processors, Wanted};
use virtio::mem::{BLOCK, Mem, Plugged};
use virtio::{Backend, Changes, Label, Transport, Windows};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending {
    PowerOff,
    Reset,
    Crash(String),
}

/// How a machine's vmm ended by a fault, in words a person can act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault<'a> {
    /// The host had no memory for it.
    NoMemory,
    /// The host's kernel refused what is named.
    Refused(&'a str),
    /// A processor of the machine faulted.
    Faulted,
}

impl Fault<'_> {
    /// The plain words, then what the vmm itself said, which finds the cause.
    pub fn said(self, vmm: &str) -> String {
        let plain = match self {
            Self::NoMemory => String::from("the host had no memory for the machine"),
            Self::Refused(what) => format!("the host's kernel refused {what}"),
            Self::Faulted => String::from("a processor of the machine faulted"),
        };
        format!("{plain}: {vmm}")
    }

    /// The fault of a processor's run that the host's kernel refused, by
    /// its error.
    pub fn of_run(error: &std::io::Error) -> Self {
        match error.raw_os_error() {
            Some(libc::ENOMEM) => Self::NoMemory,
            _ => Self::Refused("to run a processor of the machine"),
        }
    }
}

#[cfg(test)]
mod fault_tests {
    use super::Fault;

    #[test]
    fn each_fault_is_said_in_plain_words_with_what_the_vmm_said_after_them() {
        let enosys = std::io::Error::from_raw_os_error(libc::ENOSYS);
        assert_eq!(
            Fault::of_run(&enosys).said(&format!("cannot run a processor: {enosys}")),
            "the host's kernel refused to run a processor of the machine: cannot run a processor: Function not implemented (os error 38)"
        );
        let enomem = std::io::Error::from_raw_os_error(libc::ENOMEM);
        assert_eq!(
            Fault::of_run(&enomem).said(&format!("cannot run a processor: {enomem}")),
            "the host had no memory for the machine: cannot run a processor: Cannot allocate memory (os error 12)"
        );
        assert_eq!(
            Fault::Faulted.said("system event 7"),
            "a processor of the machine faulted: system event 7"
        );
    }
}

pub struct Setup<'a> {
    pub machine: &'a Machine,
    pub fittings: &'a Fittings,
    pub memory: &'a Backing,
    pub storage: &'a Storage,
    pub assets: Option<Arc<Mapping>>,
    pub out: serial::Output,
    pub endings: UnboundedSender<Ending>,
}

pub enum Beginning<'a> {
    Boot,
    Carry(&'a saved::State),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    pub cpus: u8,
    pub memory: u64,
}

impl Room {
    pub fn none(cpus: u8) -> Self {
        Self { cpus, memory: 0 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size {
    pub cpus: u32,
    pub memory: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum Unresizable {
    #[error(
        "the machine has no memory to grow into: the memory it was handed holds no more than its size"
    )]
    NoRoom,
    #[error(transparent)]
    Failed(#[from] std::io::Error),
}

pub struct Vm {
    /// Only GPU machines have to stop a device before acknowledging pause.
    gpu: Option<UnboundedSender<Ending>>,
    processors: Processors,
    root: Arc<Mutex<pci::Root>>,
    serial: Arc<Mutex<serial::Port>>,
    clock: Arc<Mutex<arch::Clock>>,
    timer: Arc<Mutex<arch::Timer>>,
    _buses: Arc<Buses>,
    _routes: Arc<Routes>,
    vm: Arc<VmFd>,
    irqchip: arch::Irqchip,
    _assets: Option<memory::Shown>,
    host: arch::Host,
    shown: arch::Shown,
    size: u64,
    room: Room,
    connector: virtio::vsock::Connector,
    maker: Arc<Maker>,
    hotplug: Arc<Hotplug>,
    presence: Arc<Presence>,
    /// The memory device's plugged memory; the device itself is found by its
    /// label, never by the slot it was made in (a restore may put it back in
    /// another).
    memory: Option<Arc<Plugged>>,
    told: tokio::sync::watch::Receiver<u64>,
    given: Arc<virtio::balloon::Given>,
    kernel: bool,
    reporting: bool,
    /// How long the last pause took, from the order until every processor
    /// was out of the machine, in microseconds.
    paused_us: std::sync::atomic::AtomicU64,
    /// An oci machine's clocks as they read when its processors were last
    /// held still (a pause, or a start or a restore left paused), put back at
    /// its resume: what it counts for itself leaves the pause out, and our
    /// part inside puts its hour right. An efi machine's are never kept: its
    /// clocks run on through a pause, and its hour with them.
    still: Mutex<Option<arch::Still>>,
    /// Whether the machine's processors are held paused: the connections to
    /// init count no silence of its while they are ([`crate::call`]).
    paused: tokio::sync::watch::Sender<bool>,
    /// Whether the processors run, for the nets plugged in again, which
    /// wait on it.
    running: Arc<Running>,
    /// The threads that plug nets in again: ended and awaited when the
    /// machine goes.
    replugs: Vec<std::thread::JoinHandle<()>>,
    /// What puts the machine's memory back in its processors' sight once it
    /// was taken out of it: none where this host's KVM cannot.
    refill: Option<refill::Refill>,
}

impl Drop for Vm {
    fn drop(&mut self) {
        self.running.end();
        self.hotplug.stop();
        for replug in self.replugs.drain(..) {
            let _ = replug.join();
        }
    }
}

#[cfg(test)]
mod running_tests {
    use std::time::Duration;

    use super::Running;

    /// A net plugged in again waits while the machine is paused, goes on
    /// once it runs, and gives up once it ends.
    #[test]
    fn what_waits_for_the_machine_to_run_waits_while_it_is_paused() {
        let running = std::sync::Arc::new(Running::new(false));
        let waiting = {
            let running = running.clone();
            std::thread::spawn(move || running.runs_after(Duration::ZERO))
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!waiting.is_finished(), "a paused machine is waited for");
        running.set(true);
        assert!(waiting.join().expect("the wait"));
        let waiting = {
            let running = running.clone();
            std::thread::spawn(move || running.runs_after(Duration::from_secs(3600)))
        };
        running.end();
        assert!(
            !waiting.join().expect("the wait"),
            "an ending machine is not waited for"
        );
    }
}

/// What each step of taking a machine's state took, in microseconds, in
/// order.
pub type Taken = Vec<(String, u128)>;

const BAR: u64 = 0x8000;
/// The name of the machine's memory device.
const MEMORY: &str = "memory";
pub const EJECT_PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

pub struct Maker {
    joins: Arc<Joins>,
    /// How the machine's disks end with it (`vhost_user::Leaving`).
    leaving: Arc<virtio::vhost_user::Leaving>,
    routes: Arc<Routes>,
    windows: Arc<Windows>,
    guest: vm_memory::GuestMemoryMmap,
    root: Arc<Mutex<pci::Root>>,
    cpus: u8,
}

#[derive(Debug, thiserror::Error)]
pub enum Unplugging {
    #[error("the machine has no {0}")]
    Missing(String),
    #[error(transparent)]
    Failed(#[from] std::io::Error),
}

/// The first wait between two tries to join again a device whose link broke,
/// doubled after each try that fails up to [`MEND_MOST`].
const MEND_FIRST: std::time::Duration = std::time::Duration::from_millis(50);
const MEND_MOST: std::time::Duration = std::time::Duration::from_secs(2);

/// Whether the machine's processors are held: a block whose link broke is
/// not joined again meanwhile, by the mend or by anything else, but at the
/// resume. A pause takes it at once, never waiting on a join in flight,
/// which an attach to a wedged storage server can make as long as it likes:
/// what that join opens, back while the machine is held, is let go again
/// and never started. A join back once the gate is open again is kept,
/// whatever holds came and went while it was out: its attach landed on this
/// worker's own storage server, which a move's receiving vmm never uses.
#[derive(Default)]
pub struct Joins(Mutex<bool>);

impl Joins {
    fn hold(&self) {
        *lock(&self.0) = true;
    }

    fn let_go(&self) {
        *lock(&self.0) = false;
    }

    fn held(&self) -> bool {
        *lock(&self.0)
    }

    /// Runs `keep` and answers true, unless the machine is held: then nothing
    /// runs.
    fn keep_if_open(&self, keep: &mut dyn FnMut()) -> bool {
        let held = lock(&self.0);
        if *held {
            return false;
        }
        keep();
        true
    }
}

/// What a device whose link broke does: one mend at a time, however many of
/// its link's threads say it broke. The mend runs on the thread of the old
/// link that saw it break, its hang-up watch or its listener for the storage
/// server's requests, which has nothing else to do: the other finds a mend
/// under way and ends.
/// What a device's mend is asked for, the strongest first.
const MEND_BROKEN: u8 = 2;
const MEND_UNJOINED: u8 = 1;

/// The mends of a device, `(broken, unjoined)`: a link that broke while it
/// ran, and a block whose driver's start found its backend out of reach.
/// One mend of the device runs at a time; one asked while it runs is run
/// after it, a broken link's before an unjoined start's, so that none is
/// lost and no two join the backend at once.
fn mending(
    root: std::sync::Weak<Mutex<pci::Root>>,
    joins: Arc<Joins>,
    label: Label,
    rejoin: Option<virtio::Rejoin>,
) -> (
    impl Fn() + Send + Sync + 'static,
    impl Fn() + Send + Sync + 'static,
) {
    use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
    let busy = Arc::new(AtomicBool::new(false));
    let wanted = Arc::new(AtomicU8::new(0));
    let run = Arc::new(move |kind: u8| {
        wanted.fetch_max(kind, Ordering::AcqRel);
        while !busy.swap(true, Ordering::AcqRel) {
            loop {
                match wanted.swap(0, Ordering::AcqRel) {
                    0 => break,
                    asked => mend(
                        &root,
                        &joins,
                        &label,
                        rejoin.as_ref(),
                        asked == MEND_UNJOINED,
                    ),
                }
            }
            busy.store(false, Ordering::Release);
            if wanted.load(Ordering::Acquire) == 0 {
                return;
            }
        }
    });
    let unjoined = Arc::clone(&run);
    (move || run(MEND_BROKEN), move || unjoined(MEND_UNJOINED))
}

/// Joins the device `label` again after its link broke, until it goes on, is
/// no longer in the machine, or the machine is held: then it is lost, and
/// the resume joins it. Its backend is joined off the PCI root's lock, which
/// the machine's processors take on every PCI access, and only the start of
/// its queues on the new link is done under it. Meanwhile the machine's
/// requests to the device wait in its queues, unanswered; once it goes on,
/// each queue starts from the last request the machine was answered.
fn mend(
    root: &std::sync::Weak<Mutex<pci::Root>>,
    joins: &Joins,
    label: &Label,
    rejoin: Option<&virtio::Rejoin>,
    only_unjoined: bool,
) {
    let began = std::time::Instant::now();
    let mut wait = MEND_FIRST;
    for tries in 1u64.. {
        if tries > 1 {
            let Some(root) = root.upgrade() else {
                return;
            };
            let root = lock(&root);
            match root.slot_of(label.kind, &label.name) {
                Some(slot) if root.waiting_at(slot) => {}
                _ => return,
            }
        }
        let joined = match joins.held() {
            true => Err(virtio::Unjoined::Held),
            false => {
                let keep = |keep: &mut dyn FnMut()| joins.keep_if_open(keep);
                rejoin.map_or(Ok(()), |rejoin| rejoin(&keep))
            }
        };
        let Some(root) = root.upgrade() else {
            return;
        };
        let mut root = lock(&root);
        let Some(slot) = root.slot_of(label.kind, &label.name) else {
            return;
        };
        let lost = match joined {
            Ok(()) if only_unjoined => root.repair_unjoined(slot),
            Ok(()) => root.repair(slot),
            Err(virtio::Unjoined::Gone) => return,
            Err(virtio::Unjoined::Held) => {
                // Lost before the gate is looked at again, under the root's
                // lock: a resume that let the gate go before this found the
                // device not lost and left it, so it is tried again here; one
                // after this finds it lost and joins it itself.
                root.lose(slot);
                if joins.held() {
                    tracing::info!(device = %label.name, "a device whose link broke while the machine is held is joined again at its resume");
                    return;
                }
                true
            }
            Err(virtio::Unjoined::Failed(error)) => {
                if tries == 1 {
                    tracing::warn!(device = %label.name, error = format!("{error:#}"), "a device whose link broke cannot be joined again yet: it is lost, and tried again until it can be had, its requests waiting meanwhile");
                }
                root.lose(slot);
                root.waiting_at(slot)
            }
        };
        drop(root);
        if !lost {
            if tries > 1 {
                tracing::info!(device = %label.name, tries, took_ms = began.elapsed().as_millis(), "a device whose link broke is joined again");
            }
            return;
        }
        std::thread::sleep(wait);
        wait = (wait * 2).min(MEND_MOST);
    }
}

impl Maker {
    fn queues(&self) -> u16 {
        u16::from(self.cpus)
    }

    fn place(&self, slot: usize, label: Label, device: Box<dyn Backend>) -> anyhow::Result<()> {
        let transport = self.function(slot, label, device)?;
        anyhow::ensure!(
            lock(&self.root).place(slot, transport),
            "the PCI slot {slot} is taken"
        );
        Ok(())
    }

    /// The function `device` is in slot `slot`, ready to go in there.
    fn function(
        &self,
        slot: usize,
        label: Label,
        mut device: Box<dyn Backend>,
    ) -> anyhow::Result<Box<dyn pci::Function>> {
        let on = |act: fn(&mut pci::Root, usize)| {
            let root = Arc::downgrade(&self.root);
            let label = label.clone();
            move || {
                if let Some(root) = root.upgrade() {
                    let mut root = lock(&root);
                    if let Some(slot) = root.slot_of(label.kind, &label.name) {
                        act(&mut root, slot);
                    }
                }
            }
        };
        let rejoin = device.rejoiner();
        let (broken, unjoined) = mending(
            Arc::downgrade(&self.root),
            self.joins.clone(),
            label.clone(),
            rejoin,
        );
        device.watch(
            Changes::with_broken(on(pci::Root::config_changed), broken).with_unjoined(unjoined),
        );
        let bar = arch::bars() + (u64::try_from(slot)? - 1) * BAR;
        let transport = Transport::new(
            label,
            device,
            self.routes.clone(),
            self.windows.clone(),
            self.guest.clone(),
            bar,
            u32::try_from(slot)? << 3,
        )?;
        Ok(Box::new(transport))
    }

    fn add(&self, label: Label, device: Box<dyn Backend>) -> anyhow::Result<usize> {
        let slot = {
            let root = lock(&self.root);
            root.free().with_context(|| root.no_free_slot())?
        };
        self.place(slot, label, device)?;
        Ok(slot)
    }

    fn block(
        &self,
        block: &Block,
        file: Option<&HostFile>,
        storage: &Storage,
        pending: Option<u16>,
    ) -> anyhow::Result<(Label, Box<dyn Backend>)> {
        let device: Box<dyn Backend> = match (file, pending) {
            (Some(path), _) => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(path.as_path())
                    .with_context(|| format!("cannot open {path} for the block {}", block.name))?;
                Box::new(virtio::block::Block::new(
                    &block.name,
                    file,
                    self.queues(),
                    storage.gamecast_image(&block.name),
                )?)
            }
            (None, Some(queues)) => Box::new(
                virtio::vhost_user::VhostUserBlock::pending(
                    storage.clone(),
                    block.volume.clone(),
                    block.name.clone(),
                    self.queues(),
                    queues,
                )
                .leaving_with(self.leaving.clone()),
            ),
            (None, None) => {
                let lease = storage.attach(&block.volume, &block.name)?;
                Box::new(
                    virtio::vhost_user::VhostUserBlock::new(
                        lease,
                        block.name.clone(),
                        self.queues(),
                    )
                    .with_context(|| {
                        format!(
                            "cannot take the block {} from the storage server",
                            block.name
                        )
                    })?
                    .leaving_with(self.leaving.clone()),
                )
            }
        };
        Ok((
            Label {
                kind: saved::Kind::Block,
                name: block.name.to_string(),
            },
            device,
        ))
    }

    fn net(&self, net: &Net, tap: &Tap) -> anyhow::Result<(Label, Box<dyn Backend>)> {
        let address = net.address.as_str().parse().with_context(|| {
            format!(
                "the net {} has the address {}, which is not an IPv4 address",
                net.name, net.address
            )
        })?;
        let device = virtio::net::Net::new(
            virtio::net::mac(address),
            tap.largest.bytes(),
            tap.tap.as_str(),
            usize::from(self.cpus),
            &self.guest,
        )
        .map_err(|unmade| match unmade {
            virtio::net::Unmade::Tap(error) => anyhow::anyhow!(
                "cannot open the tap {} for the net {}: {error}",
                tap.tap.as_str(),
                net.name
            ),
            virtio::net::Unmade::Vhost { path, error } => {
                anyhow::anyhow!("cannot open {path} for the net {}: {error}", net.name)
            }
            virtio::net::Unmade::Owned { path, error } => {
                anyhow::anyhow!("cannot set up {path} for the net {}: {error:#}", net.name)
            }
        })?;
        Ok((
            Label {
                kind: saved::Kind::Net,
                name: net.name.to_string(),
            },
            Box::new(device),
        ))
    }
}

/// How long a machine whose guest kept its old net is left before it is
/// asked again to let it go.
const ASK_AGAIN: std::time::Duration = std::time::Duration::from_secs(60);

/// Whether the machine's processors run, and whether it is ending: what a
/// net plugged in again waits on, since a guest held paused can let go of
/// nothing.
#[derive(Default)]
pub(crate) struct Running {
    state: Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}

impl Running {
    fn new(running: bool) -> Self {
        Self {
            state: Mutex::new((running, false)),
            changed: std::sync::Condvar::new(),
        }
    }

    fn set(&self, running: bool) {
        lock(&self.state).0 = running;
        self.changed.notify_all();
    }

    fn end(&self) {
        lock(&self.state).1 = true;
        self.changed.notify_all();
    }

    /// Whether the processors run now.
    fn runs(&self) -> bool {
        let (running, ending) = *lock(&self.state);
        running && !ending
    }

    /// Waits until the machine runs, for at least `least`; false once it is
    /// ending.
    fn runs_after(&self, least: std::time::Duration) -> bool {
        let until = std::time::Instant::now() + least;
        let mut state = lock(&self.state);
        loop {
            let (running, ending) = *state;
            if ending {
                return false;
            }
            let left = until.saturating_duration_since(std::time::Instant::now());
            if running && left.is_zero() {
                return true;
            }
            let wait = if running {
                left
            } else {
                std::time::Duration::from_secs(3600)
            };
            state = self
                .changed
                .wait_timeout(state, wait)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
    }
}

/// Plugs the net the machine was saved with in again under its new address,
/// once the machine runs: the new device goes in the moment the guest lets
/// the old one go, or the vmm takes it away, under the one lock, so that no
/// state is taken with neither. A guest that keeps the old one keeps it, and
/// it alone, and is asked again every [`ASK_AGAIN`] while it runs.
fn replace_stale(
    maker: &Maker,
    hotplug: &Hotplug,
    running: &Running,
    slot: usize,
    net: &Net,
    tap: &Tap,
) -> anyhow::Result<()> {
    if !running.runs_after(std::time::Duration::ZERO) {
        return Ok(());
    }
    let (label, device) = maker.net(net, tap)?;
    let new = {
        let mut root = lock(&maker.root);
        root.hold_free_but(slot)
            .with_context(|| root.no_free_slot())?
    };
    match maker.function(new, label, device) {
        Ok(function) => hotplug.replace_when_let_go(slot, new, function),
        Err(error) => {
            lock(&maker.root).let_go_of_held(new);
            return Err(error);
        }
    }
    let replaced = keep_asking(hotplug, running, slot, net, new);
    hotplug.give_up_replacing(slot);
    replaced
}

/// Asks the machine to let its old net go until the new one is in, while
/// it runs; a machine paused meanwhile keeps its old net, taken away from
/// it by none, and is asked again once it runs.
fn keep_asking(
    hotplug: &Hotplug,
    running: &Running,
    slot: usize,
    net: &Net,
    new: usize,
) -> anyhow::Result<()> {
    let mut told = false;
    loop {
        let ejected =
            hotplug.eject_unless(slot, hotplug::patience(EJECT_PATIENCE), || !running.runs())?;
        if !hotplug.replacing(slot) {
            tracing::info!(net = %net.name, ?ejected, address = %net.address, slot = new, "the net the machine was saved with is gone, and the net is plugged in again under its new address");
            return Ok(());
        }
        if !told {
            tracing::warn!(net = %net.name, ?ejected, "the machine's guest keeps the net it was saved with: the machine has that one alone, under its old address, until the guest lets it go, and the new one goes in then; it is asked again while it runs");
            told = true;
        }
        if !running.runs_after(ask_again()) {
            return Ok(());
        }
    }
}

/// [`ASK_AGAIN`], unless a test of the vmm's own set an unplug's wait.
fn ask_again() -> std::time::Duration {
    hotplug::patience(ASK_AGAIN)
}

fn present(state: &saved::State) -> Vec<usize> {
    if state.present.is_empty() {
        (0..state.processors.len()).collect()
    } else {
        state
            .present
            .iter()
            .map(|id| usize::try_from(*id).unwrap_or(usize::MAX))
            .collect()
    }
}

fn fits(state: &saved::State, most: u8, memory: &Backing) -> anyhow::Result<()> {
    fits_here(state, most)?;
    anyhow::ensure!(
        memory.keeps_contents(),
        "a machine carries on from a state only in memory that holds what it had then, and plain memory starts empty"
    );
    Ok(())
}

/// Whether `state` can be set into a machine with processors up to `most`
/// on this worker.
fn fits_here(state: &saved::State, most: u8) -> anyhow::Result<()> {
    anyhow::ensure!(
        state.architecture() == arch::ARCHITECTURE,
        "the state was taken on {:?}, and this worker is {:?}",
        state.architecture(),
        arch::ARCHITECTURE
    );
    let present = present(state);
    anyhow::ensure!(
        present.len() == state.processors.len() && !present.is_empty(),
        "the state names {} processors and holds {}",
        present.len(),
        state.processors.len()
    );
    anyhow::ensure!(
        present.iter().all(|id| *id < usize::from(most)),
        "the state is of a machine with processors up to {}, and this one has at most {most}",
        present.iter().max().copied().unwrap_or(0) + 1
    );
    Ok(())
}

fn reached(state: &saved::State) -> anyhow::Result<Room> {
    let possible = match state.possible {
        0 => present(state)
            .into_iter()
            .max()
            .map_or(state.processors.len(), |last| last + 1),
        possible => usize::try_from(possible)?,
    };
    let cpus = u8::try_from(possible)
        .ok()
        .filter(|cpus| *cpus > 0)
        .context("the state's machine has 1 to 255 processors")?;
    Ok(Room {
        cpus,
        memory: state.growth,
    })
}

fn room(machine: &Machine, size: u64) -> anyhow::Result<Room> {
    let most = machine.most.cpus.max(machine.cpus);
    let cpus = u8::try_from(most)
        .ok()
        .filter(|cpus| *cpus > 0)
        .context("a machine has 1 to 255 processors")?;
    let memory = machine.most.memory.0.saturating_sub(size) / BLOCK * BLOCK;
    Ok(Room { cpus, memory })
}

/// How long each step of making a machine took, said once it is made.
struct Steps {
    started: std::time::Instant,
    last: std::time::Instant,
    marks: Vec<(&'static str, u128)>,
}

impl Steps {
    fn new() -> Self {
        let now = std::time::Instant::now();
        Self {
            started: now,
            last: now,
            marks: Vec::new(),
        }
    }

    fn mark(&mut self, step: &'static str) {
        let now = std::time::Instant::now();
        self.marks
            .push((step, now.duration_since(self.last).as_micros()));
        self.last = now;
    }

    fn log(&self, how: &'static str) {
        let steps: Vec<String> = self
            .marks
            .iter()
            .map(|(step, us)| format!("{step}={us}"))
            .collect();
        tracing::info!(
            how,
            total_us = self.started.elapsed().as_micros(),
            steps_us = steps.join(" "),
            "the machine is made"
        );
    }
}

/// How a state's blocks and nets differ from its machine's, as a state kept
/// by a build before while a change of the machine's devices was under way:
/// those the state lacks are left out, for the worker to give after, and
/// each one only the state has is stood in for by a device that does nothing.
#[derive(Debug, Default)]
pub struct Differing {
    lacking: Vec<(saved::Kind, String)>,
    standing_in: Vec<saved::Device>,
}

impl Differing {
    pub fn of(machine: &Machine, state: &saved::State) -> Self {
        let has = |kind: saved::Kind, name: &str| {
            state
                .devices
                .iter()
                .any(|device| device.kind() == kind && device.name == name)
        };
        let named: Vec<(saved::Kind, &str)> = machine
            .blocks
            .rest
            .iter()
            .map(|block| (saved::Kind::Block, block.name.as_str()))
            .chain(
                machine
                    .nets
                    .iter()
                    .map(|net| (saved::Kind::Net, net.name.as_str())),
            )
            .collect();
        // A state of a build that kept no slots is restored in order: it is
        // taken as it is, as before.
        if state.devices.iter().all(|device| device.slot == 0) {
            return Self::default();
        }
        Self {
            lacking: named
                .iter()
                .filter(|(kind, name)| !has(*kind, name))
                .map(|(kind, name)| (*kind, (*name).to_owned()))
                .collect(),
            standing_in: state
                .devices
                .iter()
                .filter(|device| {
                    matches!(device.kind(), saved::Kind::Block | saved::Kind::Net)
                        && device.name != machine.blocks.first.name.as_str()
                        && !named
                            .iter()
                            .any(|(kind, name)| *kind == device.kind() && *name == device.name)
                })
                .cloned()
                .collect(),
        }
    }

    /// The machine built for the state: without what the state lacks.
    pub fn kept(&self, machine: &Machine) -> Machine {
        let lacks = |kind: saved::Kind, name: &str| {
            self.lacking
                .iter()
                .any(|(lacking, named)| *lacking == kind && named == name)
        };
        let mut kept = machine.clone();
        kept.blocks
            .rest
            .retain(|block| !lacks(saved::Kind::Block, block.name.as_str()));
        kept.nets
            .retain(|net| !lacks(saved::Kind::Net, net.name.as_str()));
        kept
    }

    /// The machine as it is carried on: what it was built with, and each
    /// device stood in for, with no volume or address of its own.
    pub fn carried(&self, machine: &Machine) -> Machine {
        let mut carried = self.kept(machine);
        for device in &self.standing_in {
            match device.kind() {
                saved::Kind::Block => carried.blocks.rest.push(Block {
                    name: device.name.as_str().into(),
                    volume: "".into(),
                }),
                _ => carried.nets.push(Net {
                    name: device.name.as_str().into(),
                    address: "".into(),
                }),
            }
        }
        carried
    }
}

#[cfg(test)]
mod differing_tests;

/// What a vmm builds a machine as, from the machine or from a state: a state
/// is restored only into a machine built the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shape {
    pub size: u64,
    pub queues: u8,
    pub room: Room,
    pub present: Vec<bool>,
    pub reporting: bool,
    /// Each block's name and queue count, by name.
    pub blocks: Vec<(String, u16)>,
}

impl Shape {
    fn of_machine(machine: &Machine) -> anyhow::Result<Self> {
        let size = machine.memory.0;
        let queues = u8::try_from(machine.cpus)
            .ok()
            .filter(|cpus| *cpus > 0)
            .context("a machine has 1 to 255 processors")?;
        let room = room(machine, size)?;
        Ok(Self {
            size,
            queues,
            room,
            present: (0..room.cpus).map(|id| id < queues).collect(),
            reporting: true,
            blocks: Vec::new(),
        })
    }

    pub fn of_state(state: &saved::State) -> anyhow::Result<Self> {
        let queues = u8::try_from(if state.queues == 0 {
            state.cpus
        } else {
            state.queues
        })
        .ok()
        .filter(|cpus| *cpus > 0)
        .context("the state's devices have 1 to 255 queues")?;
        let room = reached(state)?;
        let present = present(state);
        Ok(Self {
            size: state.memory,
            queues,
            room,
            present: (0..usize::from(room.cpus))
                .map(|id| present.contains(&id))
                .collect(),
            reporting: state
                .devices
                .iter()
                .any(|device| device.kind() == saved::Kind::Balloon),
            blocks: {
                let mut blocks = state
                    .devices
                    .iter()
                    .filter(|device| device.kind() == saved::Kind::Block)
                    .map(|device| {
                        let queues = device
                            .transport
                            .as_ref()
                            .map_or(0, |transport| transport.queues.len());
                        Ok((device.name.clone(), u16::try_from(queues)?))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                blocks.sort();
                blocks
            },
        })
    }

    fn cpus(&self) -> anyhow::Result<u8> {
        Ok(u8::try_from(
            self.present.iter().filter(|present| **present).count(),
        )?)
    }
}

/// How a machine came to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    Booted,
    Carried,
    Restored,
}

impl How {
    fn said(self) -> &'static str {
        match self {
            Self::Booted => "booted",
            Self::Carried => "carried on",
            Self::Restored => "restored",
        }
    }
}

/// A machine built with all but its state: its memory mapped, its devices
/// made and its processors created, none of them running.
struct Built {
    shape: Shape,
    machine: Machine,
    fittings: Fittings,
    kvm: Kvm,
    host: arch::Host,
    shown: arch::Shown,
    vm: Arc<VmFd>,
    guest: vm_memory::GuestMemoryMmap,
    routes: Arc<Routes>,
    assets: Option<memory::Shown>,
    serial: Arc<Mutex<serial::Port>>,
    interrupt: EventFd,
    out: serial::Output,
    root: Arc<Mutex<pci::Root>>,
    maker: Arc<Maker>,
    connector: virtio::vsock::Connector,
    /// The memory device's plugged memory; the device itself is found by its
    /// label, never by the slot it was made in (a restore may put it back in
    /// another).
    memory: Option<Arc<Plugged>>,
    told: tokio::sync::watch::Receiver<u64>,
    given: Arc<virtio::balloon::Given>,
    hotplug: Arc<Hotplug>,
    presence: Arc<Presence>,
    clock: Arc<Mutex<arch::Clock>>,
    timer: Arc<Mutex<arch::Timer>>,
    gate: Arc<Gate>,
    buses: Arc<Buses>,
    endings: UnboundedSender<Ending>,
    vcpus: Vec<kvm_ioctls::VcpuFd>,
    /// The processor of the machine's refill ([`refill`]), never run and
    /// never shown to the machine: none where this host's KVM cannot refill.
    helper: Option<kvm_ioctls::VcpuFd>,
    irqchip: arch::Irqchip,
    room: Room,
    giver: Arc<memory::Giver>,
    steps: Steps,
    /// Whether the processors the machine is given are in its comeback page:
    /// not yet in a build deferred until its state comes.
    presence_written: bool,
}

/// Makes the machine's processors and readies its interrupt controller for
/// them: last on x86-64, before any device on arm64, where KVM takes no irqfd
/// until its GIC is set up (virt/kvm/eventfd.c, kvm_irqfd_assign).
fn processors(
    vm: &VmFd,
    irqchip: &arch::Irqchip,
    cpus: u8,
) -> anyhow::Result<Vec<kvm_ioctls::VcpuFd>> {
    let vcpus = (0..cpus)
        .map(|id| {
            vm.create_vcpu(u64::from(id))
                .with_context(|| format!("cannot make processor {id}"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    arch::ready(vm, irqchip, &vcpus)?;
    Ok(vcpus)
}

/// The processor of the machine's refill, where this host's KVM can refill
/// ([`refill::possible`]): made after the machine's own, with an id none of
/// them has (`id`, the room's count), so that it is in no table the machine
/// is shown. With a room of 255 that id is the xAPIC's broadcast id, which
/// KVM takes as a broadcast before any processor's, so the helper is never
/// one by it. The refill is a favour, never a condition: a helper KVM will
/// not make is said, and the machine goes on without one.
fn helper(vm: &VmFd, id: u64) -> Option<kvm_ioctls::VcpuFd> {
    if !refill::possible(vm) {
        return None;
    }
    match vm.create_vcpu(id) {
        Ok(helper) => Some(helper),
        Err(error) => {
            tracing::warn!(%error, "this machine's memory is not put back in sight: KVM does not make the processor that would put it back");
            None
        }
    }
}

/// Sets the refill's helper as processor 0 at a start or a restore, once the
/// processors (and at a restore, the clock) are set: KVM keeps the machine's
/// clock only while all its processors count alike. The clock is then set
/// again, so that KVM works its masterclock out with the helper among them,
/// not only once the processor whose write matched them all runs (here the
/// helper, which never does). Whether the helper counts as processor 0: one
/// that does not puts nothing back, and is kept for the clocks alone.
fn helper_follows(vm: &VmFd, helper: &kvm_ioctls::VcpuFd, first: &kvm_ioctls::VcpuFd) -> bool {
    match arch::follow(helper, first) {
        Ok(()) => {
            if let Err(error) = arch::clock_set_again(vm) {
                tracing::warn!(
                    error = format!("{error:#}"),
                    "the machine's clock is not set again once the processor that puts its memory back in sight counts as its processors do: it may be kept less well"
                );
            }
            true
        }
        Err(error) => {
            tracing::warn!(
                error = format!("{error:#}"),
                "this machine's memory is not put back in sight: the processor that would put it back is not set as its processors are"
            );
            false
        }
    }
}

/// Sets the clocks of a machine held since `still` back (`arch::run_on`), and
/// then its refill's helper as processor 0, as at a start: KVM keeps the
/// machine's clock only while all its processors count alike, the helper
/// among them. The helper is a favour, never a condition: one whose clock
/// cannot be set is said, and the machine's own clocks are set back all the
/// same.
fn set_back(
    vm: &VmFd,
    processors: &[&kvm_ioctls::VcpuFd],
    helper: Option<&kvm_ioctls::VcpuFd>,
    still: &arch::Still,
) -> anyhow::Result<()> {
    arch::run_on(vm, processors, still)?;
    if let (Some(helper), Some(first)) = (helper, processors.first()) {
        match arch::follow_clock(helper, first) {
            // Set again once the helper counts as processor 0: KVM works its
            // masterclock out at a set of the clock, and otherwise asks it of
            // the processor whose write matched them all, here the helper,
            // which never runs.
            Ok(()) => {
                if let Err(error) = arch::clock_again(vm, still) {
                    tracing::warn!(
                        error = format!("{error:#}"),
                        "the machine's clock is not set again once the processor that puts its memory back in sight counts as its processors do: it may be kept less well"
                    );
                }
            }
            Err(error) => tracing::warn!(
                error = format!("{error:#}"),
                "the processor that puts this machine's memory back in sight does not count time as its processors do: the machine's clock may be kept less well"
            ),
        }
    }
    Ok(())
}

impl Built {
    fn make(setup: Setup<'_>, shape: Shape, defer: bool) -> anyhow::Result<Self> {
        let Setup {
            machine,
            fittings,
            memory: backing,
            storage,
            assets,
            out,
            endings,
        } = setup;
        let size = shape.size;
        let queues = shape.queues;
        let mut room = shape.room;
        let present = shape.present.clone();
        let mut steps = Steps::new();
        let kvm = Kvm::new().context("cannot open KVM")?;
        let host = arch::Host::new(&kvm)?;
        let shown = arch::shown_here(&kvm, room.cpus)?;
        let vm = Arc::new(kvm.create_vm().context("cannot create a virtual machine")?);
        if !arch::aborts_to_vmm(&vm) && cfg!(target_arch = "aarch64") {
            tracing::debug!(
                "this host's KVM gives no aborts without a syndrome: cache maintenance on the assets ends the machine"
            );
        }
        let memory::Made {
            guest,
            growth,
            giver,
        } = memory::make(backing, size, room.memory)?;
        room.memory = growth.as_ref().map_or(0, |growth| growth.size);
        arch::fits(
            arch::address_bits(&kvm),
            size,
            room,
            assets.as_ref().map_or(0, |mapping| mapping.bytes()),
        )?;
        steps.mark("vm");
        // The slots are given before the interrupt controller: a slot given
        // just after it waits two or three ticks for a grace period its
        // creation leaves under way.
        memory::register(&vm, &guest)?;
        let mut readonly = Vec::new();
        let assets = match assets {
            Some(mapping) => {
                let at = arch::assets(size, room);
                let slot = u32::try_from(guest.iter().count())?;
                let bytes = mapping.bytes();
                let shown = memory::show_readonly(&vm, slot, mapping, at)?;
                readonly.push(at..at + bytes);
                Some((shown, virtio::pmem::Pmem::new(at, bytes)))
            }
            None => None,
        };
        steps.mark("memory");
        let irqchip = arch::create(&vm, fittings.interrupt_controller, room.cpus)?;
        let early = match arch::PROCESSORS_FIRST {
            true => Some(processors(&vm, &irqchip, room.cpus)?),
            false => None,
        };
        steps.mark("chip");
        let routes = Arc::new(Routes::new(vm.clone(), irqchip.messages())?);

        let interrupt = EventFd::new(EFD_NONBLOCK)?;
        vm.register_irqfd(&interrupt, arch::SERIAL_INTERRUPT)?;
        let port = serial::Port::new(interrupt.try_clone()?, out.clone());
        let serial = Arc::new(Mutex::new(port));

        let windows = Arc::new(Windows(arch::windows(size, room)));
        let root = Arc::new(Mutex::new(match arch::host_bridge(&fittings.boot) {
            Some(identity) => pci::Root::with_host_bridge(&identity),
            None => pci::Root::new(),
        }));
        let maker = Arc::new(Maker {
            joins: Arc::default(),
            leaving: Arc::default(),
            routes: routes.clone(),
            windows,
            guest: guest.clone(),
            root: root.clone(),
            cpus: queues,
        });
        let add = |label: Label, device: Box<dyn Backend>| -> anyhow::Result<()> {
            maker.add(label, device).map(drop)
        };
        lock(&root).boots_from(machine.boot.block.as_str());
        let mut blocks: Vec<_> = machine.blocks.iter().collect();
        blocks.sort_by_key(|block| block.name != machine.boot.block);
        for block in blocks {
            let pending = match defer {
                false => None,
                true => Some(
                    shape
                        .blocks
                        .iter()
                        .find(|(name, _)| name == block.name.as_str())
                        .map(|(_, queues)| *queues)
                        .with_context(|| {
                            format!("the shape has no queues for the block {}", block.name)
                        })?,
                ),
            };
            let (label, device) =
                maker.block(block, fittings.files.get(&block.name), storage, pending)?;
            add(label, device)?;
        }
        steps.mark("disks");
        for net in &machine.nets {
            let tap = fittings
                .taps
                .get(&net.name)
                .with_context(|| format!("the net {} has no tap", net.name))?;
            let (label, device) = maker.net(net, tap)?;
            add(label, device)?;
        }
        steps.mark("nets");
        let vsock = virtio::vsock::Vsock::new().context("cannot make the machine's vsock")?;
        let connector = vsock.connector();
        add(
            Label {
                kind: saved::Kind::Vsock,
                name: "vsock".to_string(),
            },
            Box::new(vsock),
        )?;

        let assets = match assets {
            Some((shown, device)) => {
                add(
                    Label {
                        kind: saved::Kind::Assets,
                        name: "assets".to_owned(),
                    },
                    Box::new(device),
                )?;
                Some(shown)
            }
            None => None,
        };

        let (telling, told) = tokio::sync::watch::channel(0u64);
        let memory = match growth {
            Some(region) => {
                let plugged = Arc::new(Plugged::new(region, telling.clone()));
                maker.add(
                    Label {
                        kind: saved::Kind::Memory,
                        name: MEMORY.to_owned(),
                    },
                    Box::new(Mem::new(plugged.clone())),
                )?;
                Some(plugged)
            }
            None => None,
        };

        let reporting = shape.reporting;
        let given = Arc::new(virtio::balloon::Given::default());
        if reporting {
            maker.add(
                Label {
                    kind: saved::Kind::Balloon,
                    name: "balloon".to_owned(),
                },
                Box::new(virtio::balloon::Balloon::new(given.clone(), giver.clone())),
            )?;
        }

        if let Some(gpu) = virtio::gpu::Gpu::configured(backing, &guest, &endings, &kvm, &vm)? {
            add(
                Label {
                    kind: saved::Kind::Gpu,
                    name: "gpu".to_owned(),
                },
                Box::new(gpu),
            )?;
        }

        let hotplug = Arc::new(
            Hotplug::new(root.clone(), vm.clone(), arch::EVENT_INTERRUPT)
                .slots_on(arch::SLOTS_INTERRUPT, arch::TAKES_AWAY),
        );
        let gate = Arc::new(Gate::new(Wanted::Pause, present.clone()));
        let presence = Arc::new(Presence::new(gate.clone(), hotplug.clone(), telling));
        let clock = Arc::new(Mutex::new(arch::Clock::default()));
        let timer = Arc::new(Mutex::new(arch::Timer::default()));
        let mut ports = Bus::default();
        let mut mmio = Bus::default();
        arch::devices(
            &mut ports,
            &mut mmio,
            &maker.windows.0,
            serial.clone(),
            &root,
            clock.clone(),
            &endings,
            &irqchip,
            &vm,
        );
        arch::firmware_devices(&mut ports, &fittings.boot, &timer);
        mmio.insert(
            arch::HOTPLUG,
            hotplug::SIZE,
            Arc::new(Mutex::new(hotplug::Registers(hotplug.clone()))),
        );
        mmio.insert(
            arch::PROCESSORS,
            processors::SIZE,
            Arc::new(Mutex::new(processors::Registers(presence.clone()))),
        );
        // A vmm built ahead writes nothing into the machine's memory before its
        // state comes: what it is given is written as it finishes.
        arch::watch(&presence, &guest, &vm, !defer);
        let buses = Arc::new(Buses {
            #[cfg(target_arch = "aarch64")]
            affinity: match backing {
                Backing::File(_) => affinity::local(shown.midr())?,
                _ => None,
            },
            ports,
            memory: mmio,
            psci: arch::Psci::new(&vm, room.cpus, presence.clone())?,
            readonly,
        });

        steps.mark("devices");
        let vcpus = match early {
            Some(vcpus) => vcpus,
            None => processors(&vm, &irqchip, room.cpus)?,
        };
        let helper = helper(&vm, u64::from(room.cpus));
        steps.mark("processors");
        Ok(Self {
            shape,
            machine: machine.clone(),
            fittings: fittings.clone(),
            kvm,
            host,
            shown,
            vm,
            guest,
            routes,
            assets,
            serial,
            interrupt,
            out,
            root,
            maker,
            connector,
            memory,
            told,
            given,
            hotplug,
            presence,
            clock,
            timer,
            gate,
            buses,
            endings,
            vcpus,
            helper,
            irqchip,
            room,
            giver,
            steps,
            presence_written: !defer,
        })
    }

    /// Sets the machine's devices, interrupt controllers, clock, serial port
    /// and processors from `state`.
    fn set(&mut self, state: &saved::State) -> anyhow::Result<()> {
        let legacy = state
            .legacy
            .as_ref()
            .context("the state has no legacy devices")?;
        let chips = state
            .chips
            .as_ref()
            .context("the state has no interrupt controllers")?;
        if arch::CHIPS_BEFORE_DEVICES {
            arch::restore_chips(&self.vm, &self.irqchip, chips)?;
        }
        {
            let mut root = lock(&self.root);
            root.restore_owing(&state.devices, &state.owed)?;
            root.set_address(legacy.pci_address);
        }
        lock(&self.clock).set_index(u8::try_from(legacy.clock_index)?);
        lock(&self.clock).set_setting(legacy.clock_setting);
        lock(&self.timer).set_count(legacy.timer);
        if !arch::CHIPS_BEFORE_DEVICES {
            arch::restore_chips(&self.vm, &self.irqchip, chips)?;
        }
        let port = serial::Port::restore(
            legacy
                .serial
                .as_ref()
                .context("the state has no serial port")?,
            self.interrupt.try_clone()?,
            self.out.clone(),
        )?;
        *lock(&self.serial) = port;
        let saved: Vec<_> = self::present(state)
            .into_iter()
            .zip(&state.processors)
            .collect();
        if !saved.is_empty() {
            self.shown = arch::shown_saved(saved.iter().map(|(_, processor)| *processor))?;
        }
        for (id, vcpu) in self.vcpus.iter().enumerate() {
            match saved.iter().find(|(at, _)| *at == id) {
                Some((_, saved)) => arch::restore_processor(vcpu, saved, &self.host)
                    .with_context(|| format!("processor {id}"))?,
                None => match saved.first() {
                    Some((_, first)) => {
                        arch::processor_as(vcpu, first, u8::try_from(id)?, self.room.cpus)
                            .with_context(|| format!("processor {id}"))?;
                    }
                    None => arch::processor(
                        &self.kvm,
                        vcpu,
                        u8::try_from(id)?,
                        self.room.cpus,
                        arch::Entry::Later,
                    )?,
                },
            }
        }
        lock(&self.root).announce();
        self.steps.mark("set");
        Ok(())
    }

    /// Lets the processors run as `wanted`, tells the machine what `how`
    /// tells it, and hands the running machine over.
    fn finish(self, wanted: Wanted, how: How) -> anyhow::Result<Vm> {
        let paused = tokio::sync::watch::Sender::new(wanted == Wanted::Pause);
        let running = Arc::new(Running::new(wanted != Wanted::Pause));
        let mut replugs = Vec::new();
        let Built {
            shape,
            machine,
            fittings,
            kvm: _,
            host,
            shown,
            vm,
            guest,
            routes,
            assets,
            serial,
            interrupt: _,
            out: _,
            root,
            maker,
            connector,
            memory,
            told,
            given,
            hotplug,
            presence,
            clock,
            timer,
            gate,
            buses,
            endings,
            vcpus,
            helper,
            irqchip,
            room,
            giver,
            mut steps,
            presence_written,
        } = self;
        giver.seal()?;
        if !presence_written {
            arch::given(&presence, &guest);
        }
        let size = shape.size;
        let reporting = shape.reporting;
        let kernel = matches!(fittings.boot, crate::fitting::Boot::Kernel { .. });
        if how == How::Restored && kernel && comeback::resumed(&guest)? {
            arch::tell_module_once(&vm, vcpus.first())
                .context("cannot tell the machine it was moved")?;
        }
        if matches!(wanted, Wanted::Pause) {
            maker.joins.hold();
        }
        let gpu = {
            let mut root = lock(&root);
            if let Some(gpu) = root.gpu() {
                if wanted == Wanted::Run {
                    gpu.thaw();
                    anyhow::ensure!(!gpu.lost(), "the GPU cannot resume");
                }
                Some(endings.clone())
            } else {
                None
            }
        };
        gate.set(wanted);
        // The helper counts time as processor 0 now counts it, as set at the
        // start or from the state: KVM keeps the machine's clock only while
        // all its processors count alike. One KVM will not set puts nothing
        // back, and is kept for the clocks alone: KVM counts it among the
        // machine's processors whatever becomes of it.
        let refills = match (&helper, vcpus.first()) {
            (Some(helper), Some(first)) => helper_follows(&vm, helper, first),
            _ => false,
        };
        // Only an oci machine's: our part inside puts its hour right at the
        // resume. An efi machine has nothing of ours to, and its clocks run
        // on through a pause, so that its hour stays right.
        let still = match wanted {
            // The machine's processors alone: the helper is set after them,
            // as processor 0, each time their TSCs are set back.
            Wanted::Pause if kernel => {
                let clocked: Vec<_> = vcpus.iter().collect();
                Some(arch::still(&vm, &clocked)?)
            }
            _ => None,
        };
        // A machine that comes from a state has none of its memory in its
        // processors' sight: it is put back once it runs.
        let refill = helper.map(|helper| match refills {
            true => refill::Refill::start(
                helper,
                guest.clone(),
                how != How::Booted,
                wanted != Wanted::Pause,
            ),
            false => refill::Refill::idle(helper),
        });
        // A machine carried on is told before any of its processors runs, and
        // one whose guest module takes the new randomness itself runs its
        // first processor alone until it has: no other draws a number of the
        // point's meanwhile.
        if how == How::Carried {
            if kernel && comeback::knows(&guest, comeback::KNOWS_RESEEDS)? {
                gate.first_alone();
                hotplug.until_taken(Arc::clone(&gate));
            }
            arch::tell(
                &vm,
                &hotplug,
                &fittings.boot,
                comeback::known(&guest)?,
                vcpus.first(),
            )
            .context("cannot tell the machine it was carried on")?;
        }
        let processors = Processors::start(gate, vcpus, buses.clone(), endings)?;
        steps.mark("started");
        if how != How::Booted {
            let mut changed: Vec<usize> = lock(&root)
                .stale()
                .into_iter()
                .filter(|(_, label)| label.kind == saved::Kind::Block)
                .map(|(slot, _)| slot)
                .collect();
            // A state that still asked for less memory than it has is asked
            // for what it has: its guest, which read the lower ask, is told.
            if memory.as_ref().is_some_and(|plugged| plugged.take_raised())
                && let Some(slot) = lock(&root).slot_of(saved::Kind::Memory, MEMORY)
            {
                changed.push(slot);
            }
            if !changed.is_empty() {
                let root = root.clone();
                std::thread::Builder::new()
                    .name("virtax-grown".into())
                    .spawn(move || {
                        for _ in 0..5 {
                            for slot in &changed {
                                lock(&root).config_changed(*slot);
                            }
                            std::thread::sleep(std::time::Duration::from_millis(200));
                        }
                    })?;
            }
            let stale = match fittings.boot {
                crate::fitting::Boot::Firmware { .. } => lock(&root)
                    .stale()
                    .into_iter()
                    .filter(|(_, label)| label.kind == saved::Kind::Net)
                    .collect(),
                crate::fitting::Boot::Kernel { .. } => Vec::new(),
            };
            for (slot, label) in stale {
                let Some(net) = machine
                    .nets
                    .iter()
                    .find(|net| net.name.as_str() == label.name)
                else {
                    continue;
                };
                let Some(tap) = fittings.taps.get(&net.name) else {
                    continue;
                };
                let (maker, hotplug, running, net, tap) = (
                    maker.clone(),
                    hotplug.clone(),
                    running.clone(),
                    net.clone(),
                    tap.clone(),
                );
                replugs.push(
                    std::thread::Builder::new()
                        .name("virtax-replug".into())
                        .spawn(move || {
                            if let Err(error) =
                                replace_stale(&maker, &hotplug, &running, slot, &net, &tap)
                            {
                                tracing::error!(net = %net.name, error = format!("{error:#}"), "cannot plug the net in again");
                            }
                        })?,
                );
            }
        }
        steps.mark("told");
        steps.log(how.said());
        Ok(Vm {
            gpu,
            paused_us: std::sync::atomic::AtomicU64::new(0),
            still: Mutex::new(still),
            paused,
            running,
            replugs,
            refill,
            processors,
            root,
            serial,
            clock,
            timer,
            _buses: buses,
            _routes: routes,
            vm,
            irqchip,
            _assets: assets,
            host,
            shown,
            size,
            room,
            connector,
            maker,
            hotplug,
            presence,
            memory,
            told,
            given,
            kernel,
            reporting,
        })
    }
}

/// A machine built with all but its state, held until it is restored: what a
/// vmm keeps for a machine on its way to it.
pub struct Prepared(Built);

/// A register of a machine's state that this host's KVM does not take, named:
/// no state of the machine runs on this host as it is.
#[derive(Debug, thiserror::Error)]
#[error("this host does not take the machine's {0}")]
pub struct NotTaken(pub String);

/// Why a prepared machine was not restored.
pub enum NotRestored {
    /// The state is of a machine built otherwise than the one prepared.
    NotAsBuilt(Shape),
    Failed(anyhow::Error),
}

impl Prepared {
    /// As [`Vm::going`], for a machine built ahead that goes unrestored.
    pub fn going(&self) {
        self.0.maker.leaving.gone();
    }

    pub fn shape(&self) -> &Shape {
        &self.0.shape
    }

    /// Sets the prepared machine from `state` and lets it run, or holds it
    /// paused; the machine is told as a resume tells it, and nothing is
    /// fetched, opened or allocated for it.
    pub fn restore(mut self, state: &saved::State, paused: bool) -> Result<Vm, NotRestored> {
        let theirs = Shape::of_state(state).map_err(NotRestored::Failed)?;
        if theirs != self.0.shape {
            return Err(NotRestored::NotAsBuilt(self.0.shape.clone()));
        }
        fits_here(state, self.0.shape.room.cpus).map_err(NotRestored::Failed)?;
        self.0.giver.seal().map_err(NotRestored::Failed)?;
        let joined = lock(&self.0.root).join();
        if let Err(error) = joined {
            return Err(
                match error.downcast_ref::<virtio::vhost_user::OtherQueues>() {
                    Some(_) => NotRestored::NotAsBuilt(self.0.shape.clone()),
                    None => NotRestored::Failed(error),
                },
            );
        }
        self.0.steps.mark("joined");
        self.0.set(state).map_err(NotRestored::Failed)?;
        let wanted = match paused {
            true => Wanted::Pause,
            false => Wanted::Run,
        };
        self.0
            .finish(wanted, How::Restored)
            .map_err(NotRestored::Failed)
    }
}

impl Vm {
    /// Says the machine goes for good (a stop, or it powered itself off):
    /// its disks then end without waiting on their storage servers, since
    /// nothing uses its memory again.
    pub fn going(&self) {
        self.maker.leaving.gone();
    }

    /// How its disks end: once the machine is dropped, whether each storage
    /// server let go of its memory in time.
    pub fn leaving(&self) -> Arc<virtio::vhost_user::Leaving> {
        self.maker.leaving.clone()
    }

    pub fn start(setup: Setup<'_>, beginning: Beginning<'_>) -> anyhow::Result<Self> {
        Self::start_as(setup, beginning, Wanted::Run)
    }

    pub fn start_paused(setup: Setup<'_>, beginning: Beginning<'_>) -> anyhow::Result<Self> {
        Self::start_as(setup, beginning, Wanted::Pause)
    }

    fn start_as(
        setup: Setup<'_>,
        beginning: Beginning<'_>,
        wanted: Wanted,
    ) -> anyhow::Result<Self> {
        match beginning {
            Beginning::Boot => {
                let shape = Shape::of_machine(setup.machine)?;
                let mut built = Built::make(setup, shape, false)?;
                comeback::booted(&built.guest)?;
                let entry = arch::boot(
                    &built.guest,
                    built.shape.size,
                    built.shape.cpus()?,
                    built.room,
                    &built.fittings.boot,
                    built.machine.id.as_str(),
                    &built.irqchip,
                )?;
                for (id, vcpu) in built.vcpus.iter().enumerate() {
                    arch::processor(&built.kvm, vcpu, u8::try_from(id)?, built.room.cpus, entry)?;
                }
                built.steps.mark("set");
                built.finish(wanted, How::Booted)
            }
            Beginning::Carry(state) => {
                let shape = Shape::of_state(state)?;
                fits(state, shape.room.cpus, setup.memory)?;
                let differing = Differing::of(setup.machine, state);
                let kept = differing.kept(setup.machine);
                let setup = Setup {
                    machine: &kept,
                    ..setup
                };
                let mut built = Built::make(setup, shape, false)?;
                for device in &differing.standing_in {
                    tracing::warn!(kind = ?device.kind(), name = %device.name, "the state has a device the machine no longer has, as a state kept while its unplug was under way: a device that does nothing stands in for it until it is taken away");
                    built.maker.add(
                        Label {
                            kind: device.kind(),
                            name: device.name.clone(),
                        },
                        Box::new(virtio::stand_in::StandIn::of(device)?),
                    )?;
                }
                comeback::carried(&built.guest)?;
                built.set(state)?;
                built.finish(wanted, How::Carried)
            }
        }
    }

    /// Builds a machine of `shape` with all but its state, to be restored
    /// from a state of a machine built the same.
    pub fn prepare(setup: Setup<'_>, shape: Shape) -> anyhow::Result<Prepared> {
        anyhow::ensure!(
            setup.memory.keeps_contents(),
            "a machine is restored only into memory that holds what was written into it, and plain memory starts empty"
        );
        let mut built = Built::make(setup, shape, true)?;
        built.steps.log("prepared");
        built.steps = Steps::new();
        Ok(Prepared(built))
    }

    /// What this machine is built as: what a machine prepared to be restored
    /// from its state must be built as.
    /// What the machine's processors show it, kept from where it started.
    pub fn shown(&self) -> &arch::Shown {
        &self.shown
    }

    pub fn shape(&self) -> Shape {
        Shape {
            size: self.size,
            queues: self.maker.cpus,
            room: self.room,
            present: self.processors.present(),
            reporting: self.reporting,
            blocks: lock(&self.root)
                .queues_of(saved::Kind::Block)
                .into_iter()
                .map(|(name, queues)| (name, u16::try_from(queues).unwrap_or(u16::MAX)))
                .collect(),
        }
    }

    pub fn size(&self) -> Size {
        Size {
            cpus: u32::try_from(self.presence.count()).unwrap_or(u32::MAX),
            memory: self.size + self.memory.as_ref().map_or(0, |plugged| plugged.plugged()),
        }
    }

    pub fn reach(&self) -> Size {
        Size {
            cpus: u32::from(self.room.cpus),
            memory: self.size + self.room.memory,
        }
    }

    pub fn given_back(&self) -> u64 {
        self.given.bytes()
    }

    pub fn press_power(&self) -> std::io::Result<()> {
        self.hotplug.raise(hotplug::Event::Power)
    }

    pub fn told(&self) -> tokio::sync::watch::Receiver<u64> {
        self.told.clone()
    }

    pub fn resize_processors(&self, cpus: u8) -> std::io::Result<()> {
        let present = self.processors.present();
        let mut count = present.iter().filter(|present| **present).count();
        let wanted = usize::from(cpus);
        if wanted > count {
            for id in (0..present.len()).filter(|id| !present[*id]) {
                if count == wanted {
                    break;
                }
                self.presence.add(id)?;
                count += 1;
            }
        } else {
            for id in (1..present.len()).rev().filter(|id| present[*id]) {
                if count <= wanted.max(1) {
                    break;
                }
                match self.presence.remove(id, EJECT_PATIENCE)? {
                    Removed::ByTheMachine => count -= 1,
                    Removed::Kept => {
                        tracing::warn!(
                            processor = id,
                            "the machine did not give up the processor in time; it keeps it"
                        );
                        break;
                    }
                }
            }
            self.processors.kick();
        }
        Ok(())
    }

    pub fn resize_memory(&self, memory: u64) -> Result<(), Unresizable> {
        let Some(plugged) = self.memory.as_ref() else {
            // A machine with no memory it can give back keeps all it has of
            // a shrink, and its answer says so; it has none to grow into.
            if memory < self.size {
                tracing::info!(
                    asked = memory,
                    has = self.size,
                    "the machine has no memory it can give back: it keeps all it holds"
                );
                return Ok(());
            }
            return Err(Unresizable::NoRoom);
        };
        plugged.request((memory.saturating_sub(self.size) / BLOCK * BLOCK).min(plugged.size()));
        self.memory_config_changed();
        plugged.settle(EJECT_PATIENCE);
        if plugged.keep_what_is_plugged() {
            tracing::info!(
                asked = memory,
                has = self.size + plugged.plugged(),
                "the machine's guest did not give up all the memory asked within the wait: it keeps what it holds"
            );
            self.memory_config_changed();
        }
        Ok(())
    }

    /// Tells the machine that its memory device's sizes changed.
    fn memory_config_changed(&self) {
        let mut root = lock(&self.root);
        if let Some(slot) = root.slot_of(saved::Kind::Memory, MEMORY) {
            root.config_changed(slot);
        }
    }

    pub fn plug_block(
        &self,
        block: &Block,
        file: Option<&HostFile>,
        storage: &Storage,
    ) -> anyhow::Result<()> {
        let (label, device) = self.maker.block(block, file, storage, None)?;
        let slot = self.maker.add(label, device)?;
        self.hotplug.plugged(slot)?;
        Ok(())
    }

    pub fn plug_net(&self, net: &Net, tap: &Tap) -> anyhow::Result<()> {
        let (label, device) = self.maker.net(net, tap)?;
        let slot = self.maker.add(label, device)?;
        self.hotplug.plugged(slot)?;
        Ok(())
    }

    /// Whether a device may be plugged into or taken from this machine while
    /// it runs: always on x86-64; on arm64 only while its guest module says,
    /// now, that it takes the slots' changes.
    pub fn plugs(&self) -> bool {
        arch::PLUGS || comeback::knows(&self.maker.guest, comeback::KNOWS_SLOTS).unwrap_or(false)
    }

    /// Has `late` told of each device the machine lets go of after its unplug
    /// was answered Kept: that unplug is done then.
    pub fn on_let_go_late(&self, late: hotplug::LetGoLate) {
        self.hotplug.on_let_go_late(late);
    }

    pub fn unplug(&self, kind: saved::Kind, name: &str) -> Result<Ejected, Unplugging> {
        let slot = lock(&self.maker.root)
            .slot_of(kind, name)
            .ok_or_else(|| Unplugging::Missing(name.to_owned()))?;
        Ok(self
            .hotplug
            .eject(slot, hotplug::patience(EJECT_PATIENCE))?)
    }

    pub fn pause(&self) -> vcpu::Paused {
        // Said before the processors stop, so that an ask of init already on
        // its way is not taken for silence.
        self.paused.send_replace(true);
        self.running.set(false);
        let started = std::time::Instant::now();
        // Nothing of the machine's memory is put back while it is held: what
        // is under way is cut short first.
        if let Some(refill) = &self.refill {
            refill.hold();
        }
        self.maker.joins.hold();
        let paused = self.processors.pause();
        if paused == vcpu::Paused::Whole && self.kernel {
            let mut still = lock(&self.still);
            if still.is_none() {
                match self.with_clocks(|vm, vcpus, _| arch::still(vm, vcpus)) {
                    Ok(read) => *still = Some(read),
                    Err(error) => tracing::warn!(
                        "the machine's clocks are not read at its pause: it will count the pause: {error:#}"
                    ),
                }
            }
        }
        // The worker can request a renderer checkpoint as soon as pause
        // returns, before it asks the VMM to serialize the machine.
        if paused == vcpu::Paused::Whole
            && let Some(endings) = &self.gpu
        {
            let result = lock(&self.root)
                .gpu()
                .context("missing GPU")
                .and_then(|gpu| gpu.quiesce());
            if let Err(error) = result {
                let _ = endings.send(Ending::Crash(format!("cannot pause the GPU: {error:#}")));
                return vcpu::Paused::Ended;
            }
        }
        self.paused_us.store(
            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        paused
    }

    /// Lets the machine's processors run only `share` of the time; 1 lets
    /// them run freely again.
    pub fn throttle(&self, share: f64) {
        self.processors.throttle(share);
    }

    /// Lets a paused machine's processors run again, once each block whose
    /// link went down meanwhile is joined again; the names of those that
    /// cannot be had back, and the machine stays paused.
    pub fn resume(&self) -> Result<(), Vec<String>> {
        self.maker.joins.let_go();
        let lost = lock(&self.root).resume();
        if !lost.is_empty() {
            self.maker.joins.hold();
            return Err(lost);
        }
        if self.kernel
            && let Err(error) = self.tell_resumed()
        {
            tracing::warn!("the machine is resumed without its clock put right: {error:#}");
        }
        if let Some(still) = lock(&self.still).take()
            && let Err(error) =
                self.with_clocks(|vm, vcpus, helper| set_back(vm, vcpus, helper, &still))
        {
            tracing::warn!(
                "the machine's clocks are not set back at its resume: it counts the pause: {error:#}"
            );
        }
        self.paused.send_replace(false);
        self.processors.resume();
        self.running.set(true);
        if let Some(refill) = &self.refill {
            refill.run();
        }
        Ok(())
    }

    pub fn gpu_lost(&self) -> bool {
        self.gpu.is_some() && lock(&self.root).gpu().is_some_and(|gpu| gpu.lost())
    }

    /// Runs `with` on the machine, its processors and the helper of its
    /// refill if it has one, held. Only while they are parked, as at a pause.
    fn with_clocks<T>(
        &self,
        with: impl FnOnce(
            &kvm_ioctls::VmFd,
            &[&kvm_ioctls::VcpuFd],
            Option<&kvm_ioctls::VcpuFd>,
        ) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let helper = self.refill.as_ref().map(refill::Refill::helper);
        let held: Vec<_> = self
            .processors
            .vcpus()
            .iter()
            .map(|vcpu| lock(vcpu))
            .collect();
        let vcpus: Vec<&kvm_ioctls::VcpuFd> = held.iter().map(|vcpu| &**vcpu).collect();
        with(&self.vm, &vcpus, helper.as_deref())
    }

    /// Devices that could not be resumed.
    pub fn lost(&self) -> Vec<String> {
        lock(&self.root).lost()
    }

    /// The devices the machine left needing a reset, each by its kind and
    /// name: it runs on without them until it resets them.
    pub fn reset(&self) -> Vec<String> {
        lock(&self.root).reset()
    }

    fn tell_resumed(&self) -> anyhow::Result<()> {
        if comeback::resumed(&self.maker.guest)? {
            self.with_clocks(|vm, vcpus, _| arch::tell_module_once(vm, vcpus.first().copied()))
                .context("cannot tell the machine it was resumed")?;
        }
        Ok(())
    }

    pub fn save(&self) -> anyhow::Result<saved::State> {
        self.save_timed().map(|(state, _)| state)
    }

    /// Takes the machine's state as [`Vm::save`] does, and says what each
    /// step took: the pause before it, each device, each processor, the
    /// interrupt controllers.
    pub fn save_timed(&self) -> anyhow::Result<(saved::State, Taken)> {
        let mut steps: Taken = vec![(
            String::from("pause"),
            u128::from(self.paused_us.load(std::sync::atomic::Ordering::Relaxed)),
        )];
        // The serial port raises nothing while the state is read, as the PCI
        // devices are quiesced: what is typed in meanwhile waits for the
        // port, and raises once the state is taken, so that the interrupt
        // controllers' state and the port's agree.
        let serial = lock(&self.serial);
        // Once its state is taken the machine's memory may be taken out of its
        // processors' sight (a capture's write-protect): it is put back once
        // the machine runs again, but on a host that is itself a guest, where
        // each page put back costs the machine's first write to it a flush
        // of its processors' TLBs through the host's own hypervisor, more
        // than the read it saves (refill::puts_back_after_a_save).
        // A start's pass the capture's hold cut is not taken up after it
        // there either: it would put back after the capture all the same.
        if let Some(refill) = &self.refill {
            match refill::puts_back_after_a_save() {
                true => refill.due(),
                false => refill.not_due(),
            }
        }
        // A state taken while the machine is held still carries its clocks as
        // they were at the hold, not as they ran on since: so a machine paused
        // a while and then captured, hibernated or moved counts the pause no
        // more than one resumed. They stay held for the resume.
        // They are read again once put back: x86-64's TSC offset is put back
        // as an amount off what it is now, so the resume counts from here, not
        // from the hold, and a save that fails after this leaves the resume as
        // right as one that does not.
        let mut held = lock(&self.still);
        if let Some(still) = held.as_ref() {
            let started = std::time::Instant::now();
            let again = self
                .with_clocks(|vm, vcpus, helper| {
                    set_back(vm, vcpus, helper, still)?;
                    arch::still(vm, vcpus)
                })
                .context("cannot set the machine's clocks back before its state is taken")?;
            *held = Some(again);
            steps.push((String::from("clocks"), started.elapsed().as_micros()));
        }
        drop(held);
        let (devices, pci_address, owed) = {
            let mut root = lock(&self.root);
            (root.save_timed(&mut steps)?, root.address(), root.owed())
        };
        // The interrupt controllers before the processors: KVM's read of the
        // IOAPIC leaves out what it delivered, so an edge it delivers in
        // between is then in the processor's APIC read after it, and never in
        // neither.
        let early = arch::chips_early(&self.vm, &self.irqchip)?;
        #[cfg(feature = "testing")]
        save_testing::between(&self.vm);
        let present = self.processors.present();
        let started = std::time::Instant::now();
        let mut processors = Vec::new();
        for (id, vcpu) in self
            .processors
            .vcpus()
            .iter()
            .enumerate()
            .filter(|(id, _)| present.get(*id).copied().unwrap_or(false))
        {
            let reading = std::time::Instant::now();
            processors.push(
                arch::save_processor(&lock(vcpu), &self.host)
                    .with_context(|| format!("cannot save processor {id}"))?,
            );
            steps.push((format!("cpu{id}"), reading.elapsed().as_micros()));
        }
        steps.push((String::from("processors"), started.elapsed().as_micros()));
        let started = std::time::Instant::now();
        let chips = arch::save_chips(&self.vm, &self.irqchip, early)?;
        steps.push((String::from("chips"), started.elapsed().as_micros()));
        // The clock is read under one hold of its lock: two holds of it in one
        // expression would wait on each other for ever.
        let (clock_index, clock_setting) = {
            let clock = lock(&self.clock);
            (u32::from(clock.index()), clock.setting())
        };
        let state = saved::State {
            architecture: arch::ARCHITECTURE.into(),
            cpus: u32::try_from(processors.len())?,
            memory: self.size,
            present: present
                .iter()
                .enumerate()
                .filter(|(_, present)| **present)
                .map(|(id, _)| u32::try_from(id))
                .collect::<Result<_, _>>()?,
            queues: u32::from(self.maker.cpus),
            possible: u32::from(self.room.cpus),
            growth: self.room.memory,
            processors,
            chips: Some(chips),
            legacy: Some(saved::Legacy {
                serial: Some(serial.save()),
                clock_index,
                pci_address,
                clock_setting,
                timer: lock(&self.timer).count(),
            }),
            devices,
            assets: String::new(),
            owed,
        };
        drop(serial);
        Ok((state, steps))
    }

    pub fn connector(&self) -> virtio::vsock::Connector {
        self.connector.clone()
    }

    /// Whether the machine's processors are held paused, and when that
    /// changes.
    pub fn paused(&self) -> tokio::sync::watch::Receiver<bool> {
        self.paused.subscribe()
    }

    pub fn type_in(&self, bytes: &[u8]) -> usize {
        lock(&self.serial).type_in(bytes)
    }
}

#[cfg(test)]
mod reached {
    use super::*;

    fn state(processors: usize, present: &[u32], possible: u32, growth: u64) -> saved::State {
        saved::State {
            processors: vec![saved::Processor::default(); processors],
            present: present.to_vec(),
            possible,
            growth,
            ..Default::default()
        }
    }

    #[test]
    fn an_old_state_reaches_only_what_it_had() {
        assert_eq!(
            reached(&state(1, &[], 0, 0)).unwrap(),
            Room { cpus: 1, memory: 0 }
        );
        assert_eq!(
            reached(&state(2, &[0, 3], 0, 0)).unwrap(),
            Room { cpus: 4, memory: 0 }
        );
    }

    #[test]
    fn a_new_state_reaches_what_its_machine_could() {
        assert_eq!(
            reached(&state(1, &[0], 4, 3 << 30)).unwrap(),
            Room {
                cpus: 4,
                memory: 3 << 30
            }
        );
    }
}

#[cfg(test)]
mod untouched_tests;

#[cfg(test)]
mod mend_tests;

#[cfg(all(test, target_arch = "x86_64"))]
mod helper_tests {
    use super::*;

    /// The refill is a favour, never a condition: a helper KVM will not make
    /// (here an id past any KVM takes) is none, and the machine starts and
    /// runs as one without a refill does.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_helper_kvm_will_not_make_leaves_a_machine_that_starts_and_runs() {
        let vm = Kvm::new().expect("KVM").create_vm().expect("a VM");
        assert!(
            helper(&vm, u64::from(u32::MAX)).is_none(),
            "no helper, and no error"
        );
        let memory =
            vm_memory::GuestMemoryMmap::<()>::from_ranges(&[(vm_memory::GuestAddress(0), 0x10000)])
                .expect("memory");
        memory::register(&vm, &memory).expect("its slots");
        vm_memory::Bytes::write_slice(&memory, &[0xf4], vm_memory::GuestAddress(0x1000))
            .expect("a hlt");
        let mut vcpu = vm.create_vcpu(0).expect("its processor");
        let mut sregs = vcpu.get_sregs().expect("its special registers");
        sregs.cs.base = 0;
        sregs.cs.selector = 0;
        vcpu.set_sregs(&sregs).expect("set");
        let mut regs = vcpu.get_regs().expect("its registers");
        regs.rip = 0x1000;
        regs.rflags = 2;
        vcpu.set_regs(&regs).expect("set");
        assert!(
            matches!(vcpu.run().expect("it runs"), kvm_ioctls::VcpuExit::Hlt),
            "the machine runs to its hlt"
        );
    }
}

/// For the vmm's own tests: what a save does between its read of the
/// machine's interrupt controllers and its read of the processors.
#[cfg(feature = "testing")]
pub mod save_testing {
    use std::sync::Mutex;

    type Between = Box<dyn Fn(&kvm_ioctls::VmFd) + Send>;

    static BETWEEN: Mutex<Option<Between>> = Mutex::new(None);

    /// Has `between` run in every save from now on, between the two reads.
    pub fn set(between: Option<Between>) {
        *BETWEEN
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = between;
    }

    pub(super) fn between(vm: &kvm_ioctls::VmFd) {
        if let Some(between) = BETWEEN
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            between(vm);
        }
    }
}
