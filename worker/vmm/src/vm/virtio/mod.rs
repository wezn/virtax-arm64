pub mod balloon;
pub mod block;
pub mod gpu;
#[cfg(test)]
mod loop_bench;
pub mod mem;
pub mod net;
pub mod pmem;
mod ring;
pub mod stand_in;
#[cfg(test)]
mod waiting_tests;

pub use ring::Ending;
pub mod tap;
pub mod vhost_user;
pub mod vsock;

use std::sync::Arc;

use anyhow::Context;
use kvm_ioctls::{IoEventAddress, NoDatamatch};
use virtio_queue::{Queue, QueueT};
use vm_memory::{GuestAddress, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::bus::{read_le, write_le};
use super::interrupts::{Msix, Routes};
use super::pci::{self, Config, Function, Identity};
use crate::proto::saved;

pub const VERSION_1: u64 = 1 << 32;
pub const RING_EVENT_IDX: u64 = 1 << 29;
pub const RING_INDIRECT_DESC: u64 = 1 << 28;
pub const NO_VECTOR: u16 = 0xffff;

const DRIVER_OK: u8 = 4;
const FEATURES_OK: u8 = 8;
const NEEDS_RESET: u8 = 0x40;

const COMMON: u64 = 0x0000;
const COMMON_SIZE: u64 = 0x38;
const ISR: u64 = 0x1000;
const DEVICE: u64 = 0x2000;
const DEVICE_SIZE: u64 = 0x1000;
const NOTIFY: u64 = 0x3000;
const NOTIFY_MULTIPLIER: u32 = 4;
const TABLE: u64 = 0x4000;
const PENDING: u64 = 0x5000;
const BAR_SIZE: u64 = 0x8000;
// The common virtio registers occupy BAR0/1. A backend can request one
// additional 64-bit shared memory BAR for mappings managed through KVM.
const SHM_BAR: usize = pci::BAR0 + 8;

pub struct Interrupt {
    msix: Arc<Msix>,
    vector: u16,
}

impl Interrupt {
    pub fn trigger(&self) {
        self.msix.trigger(self.vector);
    }

    pub fn event(&self) -> Option<&EventFd> {
        self.msix.event(self.vector)
    }
}

pub struct Active {
    pub queue: Queue,
    pub kick: EventFd,
    pub interrupt: Interrupt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub next_avail: u16,
    pub next_used: u16,
}

impl Position {
    pub fn of(queue: &Queue) -> Self {
        Self {
            next_avail: queue.next_avail(),
            next_used: queue.next_used(),
        }
    }

    pub fn settled(next: u16) -> Self {
        Self {
            next_avail: next,
            next_used: next,
        }
    }
}

pub type Positions = Vec<Option<Position>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activated {
    ByDriver,
    AfterPause,
    FromState,
}

pub struct Activation {
    pub activated: Activated,
    pub memory: GuestMemoryMmap,
    pub features: u64,
    pub queues: Vec<Option<Active>>,
}

/// What a device tells its machine of itself: that its configuration
/// changed, and that its link to what serves it broke while it ran.
#[derive(Clone)]
pub struct Changes {
    raise: Arc<dyn Fn() + Send + Sync>,
    broken: Arc<dyn Fn() + Send + Sync>,
    unjoined: Arc<dyn Fn() + Send + Sync>,
}

impl Changes {
    pub fn new(raise: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            raise: Arc::new(raise),
            broken: Arc::new(|| {}),
            unjoined: Arc::new(|| {}),
        }
    }

    pub fn with_broken(
        raise: impl Fn() + Send + Sync + 'static,
        broken: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        Self {
            raise: Arc::new(raise),
            broken: Arc::new(broken),
            unjoined: Arc::new(|| {}),
        }
    }

    /// Has `unjoined` told that a device whose driver's start found its
    /// backend out of reach waits to be started once it is back: unlike a
    /// broken link, nothing it serves is restarted for it.
    #[must_use]
    pub fn with_unjoined(mut self, unjoined: impl Fn() + Send + Sync + 'static) -> Self {
        self.unjoined = Arc::new(unjoined);
        self
    }

    pub fn raise(&self) {
        (self.raise)();
    }

    pub fn broken(&self) {
        (self.broken)();
    }

    pub fn unjoined(&self) {
        (self.unjoined)();
    }
}

/// Joins a backend whose link broke again, as far as can be done without
/// the device: what it opens is kept in the backend, for the device to start
/// on, only through `keep`, which keeps nothing once the machine is held:
/// what was opened is then let go, and the join answers `Held`.
pub type Rejoin = Arc<dyn Fn(&Keep<'_>) -> Result<(), Unjoined> + Send + Sync>;

/// Runs what keeps a backend's join, unless the machine is held; whether it
/// ran.
pub type Keep<'a> = dyn Fn(&mut dyn FnMut()) -> bool + 'a;

/// Why a backend whose link broke is not joined again.
#[derive(Debug)]
pub enum Unjoined {
    /// The device is no longer in the machine: nothing is to be joined.
    Gone,
    /// The machine came to be held: what was joined is let go, and it is
    /// joined at the resume.
    Held,
    /// The backend cannot be had yet.
    Failed(anyhow::Error),
}

pub trait Backend: Send {
    fn id(&self) -> u16;
    fn class(&self) -> u32;
    fn features(&self) -> u64;
    fn queues(&self) -> u16;
    fn queue_size(&self) -> u16;
    fn read_config(&self, offset: u64, data: &mut [u8]);
    fn shared_memory(&self) -> Option<(u8, u64)> {
        None
    }
    /// Capturing RAM without the private writes would yield an inconsistent disk.
    fn volatile_disk(&self) -> bool {
        false
    }
    fn locate_shared_memory(&mut self, _base: u64) -> anyhow::Result<()> {
        anyhow::bail!("unexpected shared memory window")
    }
    fn activate(&mut self, activation: Activation) -> anyhow::Result<()>;
    fn quiesce(&mut self) -> anyhow::Result<Positions>;
    /// Tells the device's threads to stop and lets go of its queues: what
    /// is left to end (each thread, joined) is ended where no lock is held.
    fn reset(&mut self) -> Ending;
    /// Ends the device for good, as its machine goes (a stop, forced or
    /// not) or it is taken away: nothing of it is asked of what serves it,
    /// which takes it as gone. As a reset unless the device says otherwise.
    fn end(&mut self) -> Ending {
        self.reset()
    }
    fn watch(&mut self, _changes: Changes) {}
    /// Has what joins it again after its link broke try, off this thread:
    /// its driver's start found it out of reach.
    fn mend_later(&self) {}
    /// What joins the backend again after its link broke, done off the PCI
    /// root's lock however long it waits: `None` when joining it again
    /// waits for nothing.
    fn rejoiner(&self) -> Option<Rejoin> {
        None
    }
    /// Joins a device made before its backend could be had to that backend.
    fn join(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn adopt(&mut self, _saved: &[u8]) -> bool {
        false
    }
    fn save_more(&self, _device: &mut saved::Device) {}
    fn restore_more(&mut self, _device: &saved::Device) -> anyhow::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Label {
    pub kind: saved::Kind,
    pub name: String,
}

impl Label {
    /// The device by its kind and name, such as net eth0; a device the only
    /// one of its kind, named after it, by its name alone, such as vsock.
    pub fn shown(&self) -> String {
        let kind = match self.kind {
            saved::Kind::Block => "block",
            saved::Kind::Net => "net",
            saved::Kind::Vsock => "vsock",
            saved::Kind::Assets => "assets",
            saved::Kind::Memory => "memory",
            saved::Kind::Balloon => "balloon",
            saved::Kind::Gpu => "gpu",
        };
        if self.name == kind {
            self.name.clone()
        } else {
            format!("{kind} {}", self.name)
        }
    }
}

#[derive(Clone, Copy)]
struct Setting {
    size: u16,
    vector: u16,
    enabled: bool,
    desc: u64,
    avail: u64,
    used: u64,
}

impl Setting {
    /// Whether the driver may still set the queue's size, addresses and
    /// enable: only before it enables the queue and before DRIVER_OK, as the
    /// specification has it (4.1.4.3.2) and QEMU does. A write later would
    /// change nothing the device runs on, only what a pause, a capture or a
    /// move takes the queue up again from.
    fn writable(&self, status: u8) -> bool {
        !self.enabled && status & DRIVER_OK == 0
    }

    /// Whether the queue, as set, can be handed to its device ([`usable`]):
    /// what taking it up again after a pause or from a saved state needs.
    fn fits(&self, max: u16, memory: &GuestMemoryMmap) -> anyhow::Result<()> {
        let mut queue = Queue::new(max)?;
        queue.set_size(self.size);
        queue.set_desc_table_address(Some(self.desc as u32), Some((self.desc >> 32) as u32));
        queue.set_avail_ring_address(Some(self.avail as u32), Some((self.avail >> 32) as u32));
        queue.set_used_ring_address(Some(self.used as u32), Some((self.used >> 32) as u32));
        queue.set_ready(true);
        usable(&queue, memory)
    }
}

/// Why a device's queues could not be started: the queues the driver set
/// do not hold (the device then needs a reset, which only the driver can
/// give it), or what serves the device failed (it is lost until it can be
/// had back).
enum Unstarted {
    Queues(anyhow::Error),
    Backend(anyhow::Error),
}

pub struct Windows(pub Vec<(u64, u64)>);

impl Windows {
    fn hold(&self, base: u64, size: u64) -> bool {
        self.0
            .iter()
            .any(|(start, length)| base >= *start && base.saturating_add(size) <= start + length)
    }
}

const SAVED_CONFIG: usize = 64;

pub struct Transport {
    label: Label,
    stale: bool,
    held: Option<Positions>,
    /// Whether the device's backend was lost and could not be had back: the
    /// machine must not run on with it as if it answered.
    lost: bool,
    /// A block whose driver's start found its storage server out of reach:
    /// it is started once the server is back.
    unjoined: bool,
    /// Whether the device needs a reset because the queues the machine set
    /// cannot be used, not because the host could not start it.
    unusable: bool,
    config: Config,
    msix_at: usize,
    msix: Arc<Msix>,
    routes: Arc<Routes>,
    windows: Arc<Windows>,
    memory: GuestMemoryMmap,
    backend: Box<dyn Backend>,
    notify: Vec<EventFd>,
    registered: Option<u64>,
    device_feature_select: u32,
    driver_feature_select: u32,
    driver_features: u64,
    config_vector: u16,
    status: u8,
    generation: u8,
    queue_select: u16,
    settings: Vec<Setting>,
    /// What the device's last resets left to end once the PCI root's lock
    /// is let go.
    ending: Ending,
    /// Whether the device was started since its last reset: a driver's
    /// start of it again, before a reset, starts nothing.
    begun: bool,
    /// Whether the device needs a reset because its driver set DRIVER_OK
    /// again without one: its status is restored as it is.
    started_again: bool,
}

/// Whether a driver's `queue` can be handed to its device: inside the
/// machine's memory, and each of its parts (the descriptor table, the
/// available ring and the used ring) wholly inside one region of it. The
/// host's vhost and a vhost-user backend are given each part by where it
/// starts and read on from there in that one mapping, so a part that ran on
/// into the next region would be read and written past its mapping's end.
fn usable(queue: &Queue, memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    anyhow::ensure!(
        queue.is_valid(memory),
        "a queue lies outside the machine's memory"
    );
    anyhow::ensure!(
        parts_each_in_one_region(queue, memory),
        "a queue's ring runs from one region of the machine's memory into the next"
    );
    Ok(())
}

/// Whether the descriptor table, the available ring and the used ring of
/// `queue` each lie wholly inside one region of `memory`, at the lengths a
/// split ring of its size has, event indexes included.
pub(crate) fn parts_each_in_one_region(queue: &Queue, memory: &GuestMemoryMmap) -> bool {
    let entries = u64::from(queue.size());
    [
        (queue.desc_table(), 16 * entries),
        (queue.avail_ring(), 6 + 2 * entries),
        (queue.used_ring(), 6 + 8 * entries),
    ]
    .into_iter()
    .all(|(start, length)| {
        memory
            .find_region(GuestAddress(start))
            .is_some_and(|region| {
                start
                    .checked_add(length)
                    .is_some_and(|end| end <= region.start_addr().0 + region.len())
            })
    })
}

#[cfg(test)]
#[path = "one_region_tests.rs"]
mod one_region_tests;

impl Transport {
    pub fn new(
        label: Label,
        backend: Box<dyn Backend>,
        routes: Arc<Routes>,
        windows: Arc<Windows>,
        memory: GuestMemoryMmap,
        bar: u64,
        device: u32,
    ) -> anyhow::Result<Self> {
        let queues = backend.queues();
        let msix = Arc::new(Msix::new(routes.clone(), queues + 1, device)?);
        let mut config = Config::new(&Identity {
            vendor: 0x1af4,
            device: 0x1040 + backend.id(),
            revision: 1,
            class: backend.class(),
            subsystem_vendor: 0x1af4,
            subsystem: 0x40,
        });
        config.set32(pci::BAR0, (bar as u32 & 0xffff_fff0) | 0x4);
        config.set32(pci::BAR0 + 4, (bar >> 32) as u32);
        config.writable(
            pci::BAR0,
            &((!(BAR_SIZE as u32 - 1)) & 0xffff_fff0).to_le_bytes(),
        );
        config.writable(pci::BAR0 + 4, &[0xff; 4]);
        let mut body = Vec::new();
        body.extend_from_slice(&(msix.count() - 1).to_le_bytes());
        body.extend_from_slice(&(TABLE as u32).to_le_bytes());
        body.extend_from_slice(&(PENDING as u32).to_le_bytes());
        let msix_at = config.capability(pci::CAPABILITY_MSIX, &body);
        config.writable(msix_at + 3, &[0xc0]);
        for (kind, offset, size) in [
            (1u8, COMMON, COMMON_SIZE),
            (3, ISR, 1),
            (4, DEVICE, DEVICE_SIZE),
        ] {
            config.capability(pci::CAPABILITY_VENDOR, &vendor(kind, offset, size, None));
        }
        config.capability(
            pci::CAPABILITY_VENDOR,
            &vendor(
                2,
                NOTIFY,
                u64::from(queues) * u64::from(NOTIFY_MULTIPLIER),
                Some(NOTIFY_MULTIPLIER),
            ),
        );
        if let Some((id, size)) = backend.shared_memory() {
            shared_memory_bar(&mut config, &windows, id, size)?;
        }
        let mut express = vec![0u8; 0x3a];
        express[0..2].copy_from_slice(&(2u16 | (9 << 4)).to_le_bytes());
        config.capability(pci::CAPABILITY_EXPRESS, &express);
        let size = backend.queue_size();
        Ok(Self {
            label,
            stale: false,
            held: None,
            lost: false,
            unjoined: false,
            unusable: false,
            config,
            msix_at,
            msix,
            routes,
            windows,
            memory,
            notify: (0..queues)
                .map(|_| EventFd::new(EFD_NONBLOCK))
                .collect::<Result<_, _>>()?,
            backend,
            registered: None,
            device_feature_select: 0,
            driver_feature_select: 0,
            driver_features: 0,
            config_vector: NO_VECTOR,
            status: 0,
            generation: 0,
            queue_select: 0,
            settings: vec![
                Setting {
                    size,
                    vector: NO_VECTOR,
                    enabled: false,
                    desc: 0,
                    avail: 0,
                    used: 0,
                };
                usize::from(queues)
            ],
            ending: Ending::default(),
            begun: false,
            started_again: false,
        })
    }

    fn address(&self) -> u64 {
        (u64::from(self.config.get32(pci::BAR0 + 4)) << 32)
            | u64::from(self.config.get32(pci::BAR0) & 0xffff_fff0)
    }

    fn decoding(&self) -> Option<u64> {
        let address = self.address();
        (self.config.get16(pci::COMMAND) & pci::COMMAND_MEMORY != 0
            && self.windows.hold(address, BAR_SIZE))
        .then_some(address)
    }

    fn place_notifications(&mut self) {
        let wanted = self.decoding();
        if wanted == self.registered {
            return;
        }
        let vm = self.routes.vm();
        if let Some(old) = self.registered.take() {
            for (index, event) in self.notify.iter().enumerate() {
                let address = IoEventAddress::Mmio(old + NOTIFY + index as u64 * 4);
                let _ = vm.unregister_ioevent(event, &address, NoDatamatch);
            }
        }
        if let Some(new) = wanted {
            for (index, event) in self.notify.iter().enumerate() {
                let address = IoEventAddress::Mmio(new + NOTIFY + index as u64 * 4);
                if let Err(error) = vm.register_ioevent(event, &address, NoDatamatch) {
                    tracing::warn!(%error, "cannot place a queue's notification");
                }
            }
            self.registered = Some(new);
        }
    }

    fn selected(&mut self) -> Option<&mut Setting> {
        self.settings.get_mut(usize::from(self.queue_select))
    }

    /// The selected queue, while the driver may still set it; a write once
    /// it may not is ignored.
    fn writable(&mut self) -> Option<&mut Setting> {
        let status = self.status;
        let setting = self.settings.get_mut(usize::from(self.queue_select))?;
        if setting.writable(status) {
            return Some(setting);
        }
        tracing::debug!(device = %self.label.name, queue = self.queue_select, "a write to a queue the driver started is ignored");
        None
    }

    fn read_common(&mut self, offset: u64) -> u64 {
        let features = self.backend.features();
        let queues = self.settings.len() as u64;
        let select = self.queue_select;
        let setting = self.selected().copied();
        match offset {
            0x00 => u64::from(self.device_feature_select),
            0x04 => match self.device_feature_select {
                0 => features & 0xffff_ffff,
                1 => features >> 32,
                _ => 0,
            },
            0x08 => u64::from(self.driver_feature_select),
            0x0c => match self.driver_feature_select {
                0 => self.driver_features & 0xffff_ffff,
                1 => self.driver_features >> 32,
                _ => 0,
            },
            0x10 => u64::from(self.config_vector),
            0x12 => queues,
            0x14 => u64::from(self.status),
            0x15 => u64::from(self.generation),
            0x16 => u64::from(select),
            0x18 => setting.map_or(0, |setting| u64::from(setting.size)),
            0x1a => setting.map_or(u64::from(NO_VECTOR), |setting| u64::from(setting.vector)),
            0x1c => setting.map_or(0, |setting| u64::from(setting.enabled)),
            0x1e => u64::from(select),
            0x20 => setting.map_or(0, |setting| setting.desc),
            0x24 => setting.map_or(0, |setting| setting.desc >> 32),
            0x28 => setting.map_or(0, |setting| setting.avail),
            0x2c => setting.map_or(0, |setting| setting.avail >> 32),
            0x30 => setting.map_or(0, |setting| setting.used),
            0x34 => setting.map_or(0, |setting| setting.used >> 32),
            _ => 0,
        }
    }

    fn write_common(&mut self, offset: u64, value: u64) {
        let low = |old: u64| (old & !0xffff_ffff) | (value & 0xffff_ffff);
        let high = |old: u64| (old & 0xffff_ffff) | (value << 32);
        let vectors = self.msix.count();
        match offset {
            0x00 => self.device_feature_select = value as u32,
            0x08 => self.driver_feature_select = value as u32,
            // What the driver asks for is fixed once FEATURES_OK is set: a
            // write after it changes nothing the device runs with or saves.
            0x0c if self.status & (FEATURES_OK | DRIVER_OK) != 0 => {}
            0x0c => match self.driver_feature_select {
                0 => self.driver_features = low(self.driver_features),
                1 => self.driver_features = high(self.driver_features),
                _ => {}
            },
            0x10 => self.config_vector = vector(value, vectors),
            0x14 => self.set_status(value as u8),
            0x16 => self.queue_select = value as u16,
            0x18 => {
                if let Some(setting) = self.writable() {
                    setting.size = value as u16;
                }
            }
            0x1a => {
                if let Some(setting) = self.selected() {
                    setting.vector = vector(value, vectors);
                }
            }
            0x1c => {
                if let Some(setting) = self.writable() {
                    setting.enabled = value == 1;
                }
            }
            0x20 | 0x24 | 0x28 | 0x2c | 0x30 | 0x34 => {
                if let Some(setting) = self.writable() {
                    let field = match offset {
                        0x20 | 0x24 => &mut setting.desc,
                        0x28 | 0x2c => &mut setting.avail,
                        _ => &mut setting.used,
                    };
                    *field = if offset.is_multiple_of(8) {
                        low(*field)
                    } else {
                        high(*field)
                    };
                }
            }
            _ => {}
        }
    }

    fn set_status(&mut self, status: u8) {
        if status == 0 {
            self.reset();
            return;
        }
        // A device that needs a reset says so until the driver gives it one.
        let mut status = status | (self.status & NEEDS_RESET);
        // A driver clears no status bit but by a reset (the virtio rules):
        // one that takes back a bit of a device it started, DRIVER_OK or
        // FEATURES_OK among them, is served no more until it resets it. Its
        // status keeps what it had, with NEEDS_RESET, so that a state taken
        // afterwards holds it stopped and brings it back needing a reset. Read
        // from what the driver wrote, before what the device does not offer
        // is taken out of it below: a block whose link is down offers nothing.
        let taken_back = self.status & !status & !NEEDS_RESET;
        if self.begun && taken_back != 0 {
            self.status |= status | NEEDS_RESET;
            if self.started_again {
                return;
            }
            tracing::warn!(device = %self.label.name, taken_back = format!("{taken_back:#x}"), "a driver takes back a status bit of a device it did not reset since it started it: the device needs a reset");
            self.started_again = true;
            self.unjoined = false;
            self.held = None;
            let ended = self.backend.reset();
            self.ending = std::mem::take(&mut self.ending).and(ended);
            self.config_changed();
            return;
        }
        if status & FEATURES_OK != 0 && self.driver_features & !self.backend.features() != 0 {
            status &= !FEATURES_OK;
        }
        let starting = status & DRIVER_OK != 0 && self.status & DRIVER_OK == 0;
        self.status = status;
        if !starting {
            return;
        }
        if self.begun {
            // A driver clears no status bit (the virtio rules): one that set
            // DRIVER_OK again without a reset is told the device needs one,
            // and what served it ends once the PCI root's lock is let go.
            // Nothing is started beside it: the reset starts it afresh.
            tracing::warn!(device = %self.label.name, "a driver starts a device it did not reset since it last started it: the device needs a reset");
            self.status |= NEEDS_RESET;
            self.started_again = true;
            let ended = self.backend.reset();
            self.ending = std::mem::take(&mut self.ending).and(ended);
            self.config_changed();
            return;
        }
        if self.status & FEATURES_OK == 0 {
            // A driver that asked for what the device does not offer, or
            // never had FEATURES_OK, starts nothing: the device runs only
            // with what it offers.
            tracing::warn!(device = %self.label.name, features = format!("{:#x}", self.driver_features & !self.backend.features()), "a driver starts a device whose features it did not settle: the device needs a reset");
            self.begun = true;
            self.status |= NEEDS_RESET;
            self.config_changed();
            return;
        }
        match self.start(Activated::ByDriver, &[]) {
            Ok(()) => {}
            Err(Unstarted::Queues(error)) => {
                tracing::warn!(error = format!("{error:#}"), device = %self.label.name, "a device cannot start on the queues its driver set");
                self.unusable = true;
                self.status |= NEEDS_RESET;
            }
            Err(Unstarted::Backend(error)) => {
                tracing::error!(error = format!("{error:#}"), device = %self.label.name, "the host cannot start a device");
                self.status |= NEEDS_RESET;
                // A block's storage server may be out of reach for a while,
                // as while it starts again: the block is started as its
                // driver asked once the server is back, since a driver
                // resets no device on its own.
                if self.label.kind == saved::Kind::Block {
                    self.unjoined = true;
                    self.backend.mend_later();
                }
            }
        }
    }

    /// Starts the device's queues as the driver set them, from `positions`
    /// where it has them, and its backend with them.
    fn start(
        &mut self,
        activated: Activated,
        positions: &[Option<Position>],
    ) -> Result<(), Unstarted> {
        self.begun = true;
        let queues = self
            .queues_from(activated, positions)
            .map_err(Unstarted::Queues)?;
        if let Some((_, size)) = self.backend.shared_memory() {
            let base =
                shared_memory_base(&self.config, &self.windows, size).map_err(Unstarted::Queues)?;
            self.backend
                .locate_shared_memory(base)
                .map_err(Unstarted::Backend)?;
        }
        self.backend
            .activate(Activation {
                activated,
                memory: self.memory.clone(),
                features: self.driver_features,
                queues,
            })
            .map_err(Unstarted::Backend)
    }

    fn queues_from(
        &self,
        activated: Activated,
        positions: &[Option<Position>],
    ) -> anyhow::Result<Vec<Option<Active>>> {
        let event_idx = self.driver_features & RING_EVENT_IDX != 0;
        let max = self.backend.queue_size();
        let mut queues = Vec::with_capacity(self.settings.len());
        for (index, (setting, kick)) in self.settings.iter().zip(&self.notify).enumerate() {
            if !setting.enabled {
                queues.push(None);
                continue;
            }
            setting.fits(max, &self.memory)?;
            let mut queue = Queue::new(max)?;
            queue.set_size(setting.size);
            queue.set_desc_table_address(
                Some(setting.desc as u32),
                Some((setting.desc >> 32) as u32),
            );
            queue.set_avail_ring_address(
                Some(setting.avail as u32),
                Some((setting.avail >> 32) as u32),
            );
            queue.set_used_ring_address(
                Some(setting.used as u32),
                Some((setting.used >> 32) as u32),
            );
            queue.set_event_idx(event_idx);
            match positions.get(index) {
                Some(Some(position)) => {
                    queue.set_next_avail(position.next_avail);
                    queue.set_next_used(position.next_used);
                }
                _ if activated != Activated::ByDriver => {
                    let used = queue
                        .used_idx(&self.memory, std::sync::atomic::Ordering::Acquire)
                        .map_err(|error| {
                            anyhow::anyhow!("the used ring cannot be read: {error:?}")
                        })?
                        .0;
                    queue.set_next_avail(used);
                    queue.set_next_used(used);
                }
                _ => {}
            }
            queue.set_ready(true);
            usable(&queue, &self.memory)?;
            queues.push(Some(Active {
                queue,
                kick: kick.try_clone()?,
                interrupt: Interrupt {
                    msix: self.msix.clone(),
                    vector: setting.vector,
                },
            }));
        }
        Ok(queues)
    }

    /// Leaves the device stopped and needing a reset, telling the driver:
    /// the queues it set cannot be taken up again, and only it can set them
    /// anew. The machine runs on without the device rather than not at all.
    fn needs_reset(&mut self, error: &anyhow::Error) {
        tracing::warn!(error = format!("{error:#}"), device = %self.label.name, "a device's queues cannot be taken up again; it needs a reset by its driver");
        self.held = None;
        self.lost = false;
        self.unusable = true;
        self.status |= NEEDS_RESET;
        self.config_changed();
    }

    /// The device as its driver resets it: nothing of it goes on, so a link
    /// that broke while it ran leaves nothing to carry out again, and its
    /// next start joins the backend afresh.
    fn reset(&mut self) {
        let ended = self.backend.reset();
        self.ending = std::mem::take(&mut self.ending).and(ended);
        self.held = None;
        self.lost = false;
        self.unjoined = false;
        self.unusable = false;
        self.status = 0;
        self.begun = false;
        self.started_again = false;
        self.driver_features = 0;
        self.device_feature_select = 0;
        self.driver_feature_select = 0;
        self.config_vector = NO_VECTOR;
        self.queue_select = 0;
        let size = self.backend.queue_size();
        self.settings.fill(Setting {
            size,
            vector: NO_VECTOR,
            enabled: false,
            desc: 0,
            avail: 0,
            used: 0,
        });
    }
}

impl Transport {
    pub fn label(&self) -> &Label {
        &self.label
    }

    fn running(&self) -> bool {
        self.status & DRIVER_OK != 0 && self.status & NEEDS_RESET == 0
    }

    pub fn quiesce(&mut self) -> anyhow::Result<()> {
        if self.held.is_none() && self.running() {
            match self.backend.quiesce() {
                Ok(positions) => self.held = Some(positions),
                Err(error) if error.downcast_ref::<vhost_user::InFlight>().is_some() => {
                    tracing::error!(error = format!("{error:#}"), device = %self.label.name, "the machine's state is not taken: a block's storage server did not answer what it took; the block goes on, joined again, from the last request the machine was answered");
                    self.lost = true;
                    return Err(error);
                }
                Err(error) if self.label.kind == saved::Kind::Block => {
                    tracing::error!(error = format!("{error:#}"), device = %self.label.name, "a block's queues cannot be stopped; it goes on from the last request the machine was answered");
                    self.lost = true;
                    self.held = Some(vec![None; self.settings.len()]);
                }
                Err(error) => return Err(error),
            }
        } else if self.label.kind == saved::Kind::Gpu {
            // Even a GPU with no active queues needs its live renderer to
            // checkpoint. Keep any positions recorded at pause unchanged.
            self.backend.quiesce()?;
        }
        Ok(())
    }

    pub fn thaw(&mut self) {
        let Some(positions) = self.held.take() else {
            if self.label.kind == saved::Kind::Gpu && !self.running() {
                // A paused guest may not have loaded its GPU driver yet.
                self.lost = self.backend.quiesce().is_err();
            }
            return;
        };
        match self.start(Activated::AfterPause, &positions) {
            Ok(()) => {
                self.lost = false;
                if self.label.kind == saved::Kind::Block {
                    self.announce();
                }
            }
            Err(Unstarted::Queues(error)) if self.label.kind != saved::Kind::Gpu => {
                self.needs_reset(&error)
            }
            Err(Unstarted::Backend(error) | Unstarted::Queues(error)) => {
                tracing::error!(error = format!("{error:#}"), device = %self.label.name, "a device cannot go on; it is lost until it can be had back");
                self.held = Some(positions);
                self.lost = true;
            }
        }
    }

    /// Sets a running device going again after its backend's link broke:
    /// the backend is joined again and each queue goes on from the last
    /// request the machine was answered, so what was asked and not answered
    /// is carried out.
    pub fn repair(&mut self) {
        if self.unjoined {
            self.start_unjoined();
            return;
        }
        if !self.running() {
            return;
        }
        if self.held.is_some() {
            if self.lost {
                self.thaw();
            }
            return;
        }
        match self.start(Activated::AfterPause, &[]) {
            Ok(()) => {
                self.lost = false;
                self.announce();
                tracing::info!(device = %self.label.name, "a device whose link broke goes on");
            }
            Err(Unstarted::Queues(error)) => self.needs_reset(&error),
            Err(Unstarted::Backend(error)) => {
                tracing::error!(error = format!("{error:#}"), device = %self.label.name, "a device whose link broke cannot go on; it is lost until it can be had back");
                self.lost = true;
            }
        }
    }

    pub fn lost(&self) -> bool {
        self.lost
    }

    /// Starts a block whose driver's start found its storage server out of
    /// reach, as its driver asked, now that the server may be back; one
    /// still out of reach waits on.
    fn start_unjoined(&mut self) {
        self.status &= !NEEDS_RESET;
        match self.start(Activated::ByDriver, &[]) {
            Ok(()) => {
                self.unjoined = false;
                tracing::info!(device = %self.label.name, "a block its driver could not start is started, its storage server back");
            }
            Err(Unstarted::Queues(error)) => {
                tracing::warn!(error = format!("{error:#}"), device = %self.label.name, "a device cannot start on the queues its driver set");
                self.unjoined = false;
                self.unusable = true;
                self.status |= NEEDS_RESET;
            }
            Err(Unstarted::Backend(error)) => {
                tracing::debug!(error = format!("{error:#}"), device = %self.label.name, "a block its driver could not start waits still for its storage server");
                self.status |= NEEDS_RESET;
                // Whoever tried it (a mend, or a resume's repair while no mend
                // could run, the machine held), a mend is asked again: nothing
                // else starts it once its server is back.
                self.backend.mend_later();
            }
        }
    }

    /// The device by its kind and name, such as net eth0, when the machine
    /// started it on queues that cannot be used and so left it needing a
    /// reset. A device the host could not start is not named: that is not
    /// the machine's doing.
    pub fn needing_reset(&self) -> Option<String> {
        (self.unusable && self.status & (DRIVER_OK | NEEDS_RESET) == DRIVER_OK | NEEDS_RESET)
            .then(|| self.label.shown())
    }

    /// Raises each running queue's interrupt once, so the driver looks at
    /// what its queues hold: what was answered and not yet told is told.
    pub fn announce(&self) {
        let enabled = self.config.get16(self.msix_at + 2) & (1 << 15) != 0;
        if self.status & (DRIVER_OK | NEEDS_RESET) == DRIVER_OK | NEEDS_RESET
            && enabled
            && self.config_vector != NO_VECTOR
        {
            self.msix.trigger(self.config_vector);
        }
        if !self.running() || !enabled {
            return;
        }
        let mut raised = Vec::with_capacity(self.settings.len());
        for setting in &self.settings {
            if setting.enabled && setting.vector != NO_VECTOR && !raised.contains(&setting.vector) {
                raised.push(setting.vector);
                self.msix.trigger(setting.vector);
            }
        }
    }

    /// The features a state holds: those settled whole (once FEATURES_OK is
    /// set nothing beyond the offer was taken, and a block whose link is down
    /// offers nothing at the save though its driver runs with them), and of
    /// those not settled, only what the device offers, so that nothing
    /// beyond it is ever in a state.
    fn saved_features(&self) -> u64 {
        match self.status & FEATURES_OK != 0 {
            true => self.driver_features,
            false => self.driver_features & self.backend.features(),
        }
    }

    pub fn save(&mut self) -> anyhow::Result<saved::Device> {
        anyhow::ensure!(
            !self.backend.volatile_disk(),
            "cannot snapshot {} with a private game disk",
            self.label.shown()
        );
        anyhow::ensure!(
            self.backend.shared_memory().is_none(),
            "cannot snapshot {} with live host-visible GPU mappings",
            self.label.shown()
        );
        self.quiesce()?;
        let held = self.held.as_deref().unwrap_or_default();
        let queues = self
            .settings
            .iter()
            .enumerate()
            .map(|(index, setting)| saved::Queue {
                size: u32::from(setting.size),
                vector: u32::from(setting.vector),
                enabled: setting.enabled,
                desc: setting.desc,
                avail: setting.avail,
                used: setting.used,
                position: held
                    .get(index)
                    .copied()
                    .flatten()
                    .map(|position| saved::Position {
                        next_avail: u32::from(position.next_avail),
                        next_used: u32::from(position.next_used),
                    }),
            })
            .collect();
        let mut device = saved::Device {
            kind: self.label.kind.into(),
            name: self.label.name.clone(),
            config: self.config.bytes().to_vec(),
            transport: Some(saved::Transport {
                device_feature_select: self.device_feature_select,
                driver_feature_select: self.driver_feature_select,
                driver_features: self.saved_features(),
                config_vector: u32::from(self.config_vector),
                status: u32::from(self.status),
                generation: u32::from(self.generation),
                queue_select: u32::from(self.queue_select),
                queues,
                started_again: self.started_again,
            }),
            msix: Some(self.msix.save()),
            slot: 0,
            device_config: {
                let mut config = vec![0; SAVED_CONFIG];
                self.backend.read_config(0, &mut config);
                config
            },
            plugged: None,
            next_port: 0,
            pairs_used: 0,
        };
        self.backend.save_more(&mut device);
        Ok(device)
    }

    pub fn config_changed(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        if self.config_vector != NO_VECTOR {
            self.msix.trigger(self.config_vector);
        }
    }

    pub fn restore(&mut self, device: &saved::Device) -> anyhow::Result<()> {
        let name = self.label.name.clone();
        anyhow::ensure!(
            device.kind() == self.label.kind && device.name == name,
            "the state has the device {} where the machine has {name}",
            device.name
        );
        if self.label.kind == saved::Kind::Gpu {
            anyhow::ensure!(
                device.config.starts_with(&self.config.bytes()[..4]),
                "incompatible saved GPU PCI identity"
            );
        }
        self.stale = self.backend.adopt(&device.device_config);
        self.backend
            .restore_more(device)
            .with_context(|| format!("{name} cannot take its state back"))?;
        let transport = device
            .transport
            .as_ref()
            .with_context(|| format!("the state of {name} has no transport"))?;
        anyhow::ensure!(
            transport.queues.len() == self.settings.len(),
            "the state of {name} has {} queues where it now has {}",
            transport.queues.len(),
            self.settings.len()
        );
        // Features settled (FEATURES_OK) that the device no longer offers
        // are refused: its driver runs with them. Unsettled ones were never
        // in force, and are left out (a state of a build before kept them).
        let beyond = transport.driver_features & !self.backend.features();
        let settled = transport.status & u32::from(FEATURES_OK) != 0;
        anyhow::ensure!(
            beyond == 0 || !settled,
            "{name} was using features {beyond:#x} that it no longer offers"
        );
        if beyond != 0 {
            tracing::warn!(device = %name, features = format!("{beyond:#x}"), "a saved device holds features its driver asked for and never had: they are left out");
        }
        self.config.restore(&device.config)?;
        self.msix.restore(
            device
                .msix
                .as_ref()
                .with_context(|| format!("the state of {name} has no interrupts"))?,
        )?;
        let narrow = |value: u32| u16::try_from(value).context("a saved number is out of range");
        let byte = |value: u32| u8::try_from(value).context("a saved number is out of range");
        self.device_feature_select = transport.device_feature_select;
        self.driver_feature_select = transport.driver_feature_select;
        // Settled, they are taken whole: the check above refused any bit
        // beyond the offer, and a block whose link is down offers nothing
        // now though its driver runs with them.
        self.driver_features = match settled {
            true => transport.driver_features,
            false => transport.driver_features & self.backend.features(),
        };
        self.config_vector = narrow(transport.config_vector)?;
        self.status = byte(transport.status)?;
        self.begun = self.status & DRIVER_OK != 0;
        self.started_again = transport.started_again;
        self.generation = byte(transport.generation)?;
        self.queue_select = narrow(transport.queue_select)?;
        let mut positions = Vec::with_capacity(transport.queues.len());
        for (setting, queue) in self.settings.iter_mut().zip(&transport.queues) {
            *setting = Setting {
                size: narrow(queue.size)?,
                vector: narrow(queue.vector)?,
                enabled: queue.enabled,
                desc: queue.desc,
                avail: queue.avail,
                used: queue.used,
            };
            positions.push(
                queue
                    .position
                    .map(|position| {
                        Ok::<_, anyhow::Error>(Position {
                            next_avail: narrow(position.next_avail)?,
                            next_used: narrow(position.next_used)?,
                        })
                    })
                    .transpose()?,
            );
        }
        self.place_notifications();
        let left_by_its_link = self.label.kind == saved::Kind::Block
            && !self.started_again
            && self.status & (DRIVER_OK | FEATURES_OK) == DRIVER_OK | FEATURES_OK
            && self.status & NEEDS_RESET != 0;
        if left_by_its_link {
            tracing::info!(device = %name, "a block left needing a reset when its link went down goes on where its requests stood");
            self.status &= !NEEDS_RESET;
        }
        if self.status & (DRIVER_OK | FEATURES_OK) == DRIVER_OK {
            // Started by a build before without its features settled: it
            // comes back as this build answers such a start, needing a reset.
            self.status |= NEEDS_RESET;
        }
        self.unusable = self.status & (DRIVER_OK | NEEDS_RESET) == DRIVER_OK | NEEDS_RESET
            && self.queues_from(Activated::FromState, &positions).is_err();
        if self.running() && self.label.kind == saved::Kind::Gpu {
            // A restored machine may stay paused. Validate the rings now,
            // but leave pending commands untouched until it actually runs.
            let queues = self.queues_from(Activated::FromState, &positions)?;
            for (active, position) in queues.iter().zip(&positions) {
                gpu::validate(&self.memory, active.as_ref().map(|a| &a.queue), *position)?;
            }
            self.held = Some(positions);
        } else if self.running() {
            match self.start(Activated::FromState, &positions) {
                Ok(()) => {}
                // Queues the driver set that cannot be taken up (as a driver
                // could set them before writes were ignored once it started)
                // leave the device needing a reset, and the machine comes back:
                // otherwise the state could never be had back.
                Err(Unstarted::Queues(error)) => {
                    tracing::warn!(error = format!("{error:#}"), device = %name, "a device's saved queues cannot be taken up; it comes back needing a reset by its driver");
                    self.unusable = true;
                    self.status |= NEEDS_RESET;
                    self.generation = self.generation.wrapping_add(1);
                }
                // A block its link left needing a reset, whose storage server
                // is still out of reach: the machine comes back without it,
                // and it is started once the server is back, as one whose
                // driver's start found it so.
                Err(Unstarted::Backend(error)) if left_by_its_link => {
                    tracing::warn!(error = format!("{error:#}"), device = %name, "a block its link left needing a reset cannot be joined yet: the machine comes back, and the block is started once its storage server is back");
                    self.status |= NEEDS_RESET;
                    self.unjoined = true;
                    self.backend.mend_later();
                }
                Err(Unstarted::Backend(error)) => {
                    return Err(error.context(format!("{name} cannot go on")));
                }
            }
        }
        Ok(())
    }
}

fn vector(value: u64, count: u16) -> u16 {
    match u16::try_from(value) {
        Ok(vector) if vector < count => vector,
        _ => NO_VECTOR,
    }
}

fn shared_memory_bar(
    config: &mut Config,
    windows: &Windows,
    id: u8,
    size: u64,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        size.is_power_of_two() && size >= 4096,
        "invalid shared memory size"
    );
    let mask = !(size - 1);
    let base = windows
        .0
        .iter()
        .rev()
        .find_map(|&(at, len)| {
            let base = at.checked_add(len)?.checked_sub(size)? & mask;
            (base >= at && base >= (1 << 32)).then_some(base)
        })
        .context("no high PCI window for shared memory")?;
    config.set32(SHM_BAR, base as u32 | 0xc); // prefetchable 64-bit BAR
    config.set32(SHM_BAR + 4, (base >> 32) as u32);
    config.writable(SHM_BAR, &mask.to_le_bytes());

    // virtio_pci_cap64: cfg_type SHARED_MEMORY_CFG, BAR2, zero offset.
    let mut body = vendor(8, 0, size, None);
    body[0] = 24;
    body[2] = 2;
    body[3] = id;
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&((size >> 32) as u32).to_le_bytes());
    config.capability(pci::CAPABILITY_VENDOR, &body);
    Ok(())
}

fn shared_memory_base(config: &Config, windows: &Windows, size: u64) -> anyhow::Result<u64> {
    let base =
        (u64::from(config.get32(SHM_BAR + 4)) << 32) | u64::from(config.get32(SHM_BAR) & !0xf);
    anyhow::ensure!(
        base >= (1 << 32) && base.is_multiple_of(size) && windows.hold(base, size),
        "invalid host-visible GPU BAR"
    );
    Ok(base)
}

fn vendor(kind: u8, offset: u64, size: u64, multiplier: Option<u32>) -> Vec<u8> {
    let length: u8 = if multiplier.is_some() { 20 } else { 16 };
    let mut body = vec![length, kind, 0, 0, 0, 0];
    body.extend_from_slice(&(offset as u32).to_le_bytes());
    body.extend_from_slice(&(size as u32).to_le_bytes());
    if let Some(multiplier) = multiplier {
        body.extend_from_slice(&multiplier.to_le_bytes());
    }
    body
}

impl Function for Transport {
    fn relocate(&mut self, slot: usize) {
        self.msix
            .set_device(u32::try_from(slot).unwrap_or(u32::MAX) << 3);
    }

    fn join(&mut self) -> anyhow::Result<()> {
        self.backend.join()
    }

    fn ending(&mut self) -> Ending {
        std::mem::take(&mut self.ending)
    }

    fn queues(&self) -> usize {
        self.settings.len()
    }

    fn lost(&self) -> bool {
        Transport::lost(self)
    }

    fn reset(&self) -> Option<String> {
        Transport::needing_reset(self)
    }

    fn repair(&mut self) {
        Transport::repair(self);
    }

    fn lose(&mut self) {
        if self.running() {
            self.lost = true;
        }
    }

    fn unjoined(&self) -> bool {
        self.unjoined
    }

    fn announce(&self) {
        Transport::announce(self);
    }

    fn label(&self) -> &Label {
        &self.label
    }

    fn stale(&self) -> bool {
        self.stale
    }

    fn config_read(&mut self, offset: usize, data: &mut [u8]) {
        self.config.read(offset, data);
    }

    fn config_write(&mut self, offset: usize, data: &[u8]) {
        // A running device may have live KVM slots at the assigned BAR.
        // Only allow relocation before activation or after a device reset.
        if self.begun
            && self.backend.shared_memory().is_some()
            && offset < SHM_BAR + 8
            && offset + data.len() > SHM_BAR
        {
            return;
        }
        self.config.write(offset, data);
        let control = self.msix_at + 2;
        if offset < control + 2 && offset + data.len() > control {
            let flags = self.config.get16(control);
            self.msix
                .set_control(flags & (1 << 15) != 0, flags & (1 << 14) != 0);
        }
        self.place_notifications();
    }

    fn bar(&self) -> Option<(u64, u64)> {
        self.decoding().map(|address| (address, BAR_SIZE))
    }

    fn bar_read(&mut self, offset: u64, data: &mut [u8]) {
        match offset {
            COMMON..0x38 => {
                let value = self.read_common(offset);
                write_le(data, value);
            }
            ISR => write_le(data, 0),
            DEVICE..0x3000 => self.backend.read_config(offset - DEVICE, data),
            TABLE..PENDING => self.msix.read_table(offset - TABLE, data),
            PENDING..BAR_SIZE => self.msix.read_pending(offset - PENDING, data),
            _ => data.fill(0),
        }
    }

    fn bar_write(&mut self, offset: u64, data: &[u8]) {
        let value = read_le(data);
        match offset {
            0x20 | 0x28 | 0x30 if data.len() == 8 => {
                self.write_common(offset, value & 0xffff_ffff);
                self.write_common(offset + 4, value >> 32);
            }
            COMMON..0x38 => self.write_common(offset, value),
            NOTIFY..TABLE => {
                if let Some(event) = self
                    .notify
                    .get(usize::try_from((offset - NOTIFY) / 4).unwrap_or(usize::MAX))
                {
                    let _ = event.write(1);
                }
            }
            TABLE..PENDING => self.msix.write_table(offset - TABLE, data),
            _ => {}
        }
    }

    fn quiesce(&mut self) -> anyhow::Result<()> {
        Self::quiesce(self)
    }

    fn thaw(&mut self) {
        Self::thaw(self);
    }

    fn save(&mut self) -> anyhow::Result<saved::Device> {
        Self::save(self)
    }

    fn restore(&mut self, device: &saved::Device) -> anyhow::Result<()> {
        Self::restore(self, device)
    }

    fn config_changed(&mut self) {
        Self::config_changed(self);
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        // The machine goes, or the device is taken away: it is ended, never
        // reset, so that nothing waits on what serves it.
        let _ended = self.backend.end();
        let wanted = self.registered;
        if let Some(old) = wanted {
            for (index, event) in self.notify.iter().enumerate() {
                let address = IoEventAddress::Mmio(old + NOTIFY + index as u64 * 4);
                let _ = self
                    .routes
                    .vm()
                    .unregister_ioevent(event, &address, NoDatamatch);
            }
        }
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
