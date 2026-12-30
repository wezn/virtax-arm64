mod acpi;
mod boot;
mod cpu;
mod firmware;
mod layout;
mod legacy;
mod shown;
mod smbios;
mod state;

use std::sync::{Arc, Mutex};

use kvm_bindings::{
    KVM_IRQ_ROUTING_IRQCHIP, KVM_IRQ_ROUTING_MSI, KVM_IRQCHIP_IOAPIC, kvm_irq_routing_entry,
    kvm_msi,
};
use kvm_ioctls::{Kvm, VcpuFd, VmFd};
use tokio::sync::mpsc::UnboundedSender;
use vm_memory::GuestMemoryMmap;

pub use layout::{COMEBACK, GENERATION, Stretch, ram};
pub use legacy::{AcpiTimer as Timer, Clock};
pub use shown::{NotShown, Shown};
pub use state::{
    Host, Still, chips_early, clock_again, clock_set_again, follow, follow_clock, msrs_carried,
    msrs_here, processor_as, restore_chips, restore_processor, run_on, save_chips, save_processor,
    shown_here, shown_saved, still,
};

pub const ARCHITECTURE: crate::proto::saved::Architecture =
    crate::proto::saved::Architecture::X8664;

use crate::fitting::Boot;
use crate::vm::bus::{Bus, Shared, shared};
use crate::vm::hotplug::{Event, Hotplug};
use crate::vm::pci::{self, Root, Window};
use crate::vm::{Ending, Room};

pub const SERIAL_INTERRUPT: u32 = layout::SERIAL_IRQ;
pub const EVENT_INTERRUPT: u32 = layout::EVENT_IRQ;
pub const HOTPLUG: u64 = layout::HOTPLUG;
pub const PROCESSORS: u64 = layout::PROCESSORS;

pub const PINS: u32 = 24;

/// A machine with nothing but its interrupt controller, for tests that make
/// devices against KVM.
#[cfg(test)]
pub fn machine_for_tests() -> VmFd {
    let vm = Kvm::new().expect("KVM").create_vm().expect("a VM");
    vm.create_irq_chip().expect("an interrupt chip");
    vm
}

/// arm64's ask for aborts without a syndrome: x86-64's KVM emulates what it
/// traps, and has none to give.
pub fn aborts_to_vmm(_vm: &VmFd) -> bool {
    false
}

pub struct Psci;

impl Psci {
    pub fn new(
        _vm: &VmFd,
        _count: u8,
        _presence: Arc<crate::vm::processors::Presence>,
    ) -> anyhow::Result<Self> {
        Ok(Self)
    }

    pub fn seed(&self, _vcpus: &[VcpuFd]) {}

    pub fn here(&self, _id: usize, _thread: libc::pthread_t) {}

    pub fn before_run(&self, _id: usize, _vcpu: &VcpuFd) {}

    pub fn call(&self, _id: usize, _vcpu: &VcpuFd, function: u64, _kick: impl Fn(libc::pthread_t)) {
        tracing::debug!(function, "unhandled exit: a hypercall");
    }
}

pub fn watch(
    _presence: &crate::vm::processors::Presence,
    _memory: &GuestMemoryMmap,
    _vm: &Arc<VmFd>,
    _now: bool,
) {
}

/// As arm64's: nothing is written into the machine's memory here.
pub fn given(_presence: &crate::vm::processors::Presence, _memory: &GuestMemoryMmap) {}
pub const PROCESSORS_FIRST: bool = false;
/// A running machine is told of a device plugged in or taken away (ACPI).
pub const PLUGS: bool = true;
/// Changes of the slots are told on the events' line (ACPI), and a device not
/// given up in time is taken away.
pub const SLOTS_INTERRUPT: u32 = EVENT_INTERRUPT;
pub const TAKES_AWAY: bool = true;
pub const CHIPS_BEFORE_DEVICES: bool = false;

pub struct Irqchip;

/// How a machine's message interrupts are routed: by the IOAPIC's MSI, as
/// ever on x86-64, which has no interrupt controller to choose.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Messages;

impl Messages {
    pub fn route(
        self,
        gsi: u32,
        low: u32,
        high: u32,
        data: u32,
        device: u32,
    ) -> Option<kvm_irq_routing_entry> {
        Some(message_route(gsi, low, high, data, device))
    }

    pub fn most(self) -> Option<u32> {
        None
    }
}

impl Irqchip {
    pub fn messages(&self) -> Messages {
        Messages
    }
}

/// An x86-64 host gives no interrupt controller to choose.
pub fn controllers() -> Vec<crate::fitting::InterruptController> {
    Vec::new()
}

pub fn create(
    vm: &VmFd,
    controller: crate::fitting::InterruptController,
    _cpus: u8,
) -> anyhow::Result<Irqchip> {
    anyhow::ensure!(
        controller == crate::fitting::InterruptController::GicV3,
        "only an arm64 machine has an interrupt controller to choose"
    );
    vm.set_tss_address(0xfffb_d000)?;
    vm.create_irq_chip()?;
    Ok(Irqchip)
}

pub fn ready(_vm: &VmFd, _irqchip: &Irqchip, _vcpus: &[VcpuFd]) -> anyhow::Result<()> {
    Ok(())
}

pub fn pin_route(pin: u32) -> kvm_irq_routing_entry {
    let mut entry = kvm_irq_routing_entry {
        gsi: pin,
        type_: KVM_IRQ_ROUTING_IRQCHIP,
        ..Default::default()
    };
    entry.u.irqchip.irqchip = KVM_IRQCHIP_IOAPIC;
    entry.u.irqchip.pin = pin;
    entry
}

fn message_route(gsi: u32, low: u32, high: u32, data: u32, _device: u32) -> kvm_irq_routing_entry {
    let mut entry = kvm_irq_routing_entry {
        gsi,
        type_: KVM_IRQ_ROUTING_MSI,
        ..Default::default()
    };
    entry.u.msi.address_lo = low;
    entry.u.msi.address_hi = high;
    entry.u.msi.data = data;
    entry
}

const FIRST_PROCESSOR: u32 = layout::LAPIC as u32;
const NMI: u32 = 0b100 << 8;

/// Tells a machine carried on: its generation changed, and, when it was
/// started by kernel and its guest module is there to take it (`module`), the
/// module, by an NMI unless its first processor holds one already
/// ([`tell_module_once`]). A machine with no module is sent none: nothing in
/// it would take it.
pub fn tell(
    vm: &VmFd,
    hotplug: &Hotplug,
    how: &Boot,
    module: bool,
    first: Option<&VcpuFd>,
) -> anyhow::Result<()> {
    hotplug.raise(Event::Generation)?;
    if let Boot::Kernel { .. } = how
        && module
    {
        tell_module_once(vm, first)?;
    }
    Ok(())
}

/// Whether `first`, the machine's first processor, holds an NMI injected or
/// pending: one its state carried, whose delivery a save's exit cut short.
pub fn nmi_in_flight(first: &VcpuFd) -> anyhow::Result<bool> {
    let events = first.get_vcpu_events()?;
    Ok(events.nmi.injected != 0 || events.nmi.pending != 0)
}

/// Tells the guest module, once: by an NMI to the first processor, unless
/// that processor holds one already. That one is delivered after the page
/// shows what changed, so the module's handler claims it; a second would
/// find nothing new and be told by the guest as an NMI of unknown reason.
pub fn tell_module_once(vm: &VmFd, first: Option<&VcpuFd>) -> anyhow::Result<()> {
    if let Some(first) = first
        && nmi_in_flight(first)?
    {
        tracing::info!(
            "the machine's first processor holds an NMI already: it tells the guest module, and none more is sent"
        );
        return Ok(());
    }
    tell_module(vm)
}

pub fn tell_module(vm: &VmFd) -> anyhow::Result<()> {
    vm.signal_msi(kvm_msi {
        address_lo: FIRST_PROCESSOR,
        data: NMI,
        ..Default::default()
    })?;
    Ok(())
}

pub fn windows(size: u64, room: Room) -> Vec<(u64, u64)> {
    let below = layout::above(size) - layout::top(size);
    [
        (layout::MMIO32, layout::MMIO32_SIZE),
        (layout::top(size), below),
        (layout::mmio64(size, room.memory), layout::MMIO64_SIZE),
    ]
    .into_iter()
    .filter(|(_, length)| *length > 0)
    .collect()
}

pub fn host_bridge(how: &Boot) -> Option<pci::Identity> {
    match how {
        Boot::Kernel { .. } => None,
        Boot::Firmware { .. } => Some(pci::Identity {
            vendor: HOST_BRIDGE_VENDOR,
            device: HOST_BRIDGE_DEVICE,
            revision: 0,
            class: HOST_BRIDGE_CLASS,
            subsystem_vendor: 0,
            subsystem: 0,
        }),
    }
}

const HOST_BRIDGE_VENDOR: u16 = 0x8086;
const HOST_BRIDGE_DEVICE: u16 = 0x0d57;
const HOST_BRIDGE_CLASS: u32 = 0x06_0000;

pub fn assets(size: u64, room: Room) -> u64 {
    layout::assets(size, room.memory)
}

pub fn growth(size: u64) -> u64 {
    layout::above(size)
}

/// An x86-64 VM's addresses are not bounded here.
pub fn address_bits(_kvm: &Kvm) -> u32 {
    u32::MAX
}

/// Every machine fits an x86-64 VM's addresses.
pub fn fits(_bits: u32, _size: u64, _room: Room, _assets: u64) -> anyhow::Result<()> {
    Ok(())
}

pub fn bars() -> u64 {
    layout::MMIO32
}

#[expect(
    clippy::too_many_arguments,
    reason = "each architecture's devices from one call"
)]
pub fn devices(
    ports: &mut Bus,
    memory: &mut Bus,
    windows: &[(u64, u64)],
    serial: Shared,
    root: &Arc<Mutex<Root>>,
    clock: Arc<Mutex<Clock>>,
    endings: &UnboundedSender<Ending>,
    _irqchip: &Irqchip,
    _vm: &Arc<VmFd>,
) {
    ports.insert(u64::from(layout::SERIAL), 8, serial);
    ports.insert(
        u64::from(layout::I8042),
        5,
        shared(legacy::Keyboard::new(endings.clone())),
    );
    ports.insert(
        u64::from(layout::POWER),
        3,
        shared(legacy::Power::new(endings.clone())),
    );
    ports.insert(u64::from(layout::CLOCK), 2, clock);
    let (ecam, configuration) = pci::devices(root);
    ports.insert(u64::from(layout::PCI_PORTS), 8, configuration);
    memory.insert(layout::ECAM, layout::ECAM_SIZE, ecam);
    for (base, length) in windows.iter().copied() {
        memory.insert(
            base,
            length,
            shared(Window {
                root: root.clone(),
                base,
            }),
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry {
    Kernel(u64),
    Firmware(u64),
    Later,
}

pub fn firmware_devices(ports: &mut Bus, how: &Boot, timer: &Arc<Mutex<Timer>>) {
    if let Boot::Firmware { .. } = how {
        ports.insert(u64::from(layout::ACPI_TIMER), 4, timer.clone());
    }
}

pub fn boot(
    memory: &GuestMemoryMmap,
    size: u64,
    cpus: u8,
    room: Room,
    how: &Boot,
    machine: &str,
    _irqchip: &Irqchip,
) -> anyhow::Result<Entry> {
    let timer = match how {
        Boot::Kernel { .. } => None,
        Boot::Firmware { .. } => Some(layout::ACPI_TIMER),
    };
    acpi::write(memory, size, cpus, room, timer)?;
    match how {
        Boot::Kernel {
            kernel,
            command_line,
            initramfs,
        } => {
            let entry = boot::load(
                memory,
                size,
                &boot::Kernel {
                    kernel,
                    command_line,
                    initramfs: initramfs.as_ref(),
                },
            )?;
            cpu::long_mode(memory)?;
            Ok(Entry::Kernel(entry))
        }
        Boot::Firmware { firmware } => {
            let entry = firmware::load(memory, size, firmware)?;
            smbios::write(memory, machine)?;
            cpu::protected_mode(memory)?;
            Ok(Entry::Firmware(entry))
        }
    }
}

pub fn processor(kvm: &Kvm, vcpu: &VcpuFd, id: u8, count: u8, entry: Entry) -> anyhow::Result<()> {
    vcpu.set_cpuid2(&cpu::cpuid(kvm, u32::from(id), u32::from(count))?)?;
    cpu::msrs(vcpu)?;
    match entry {
        Entry::Kernel(entry) => cpu::registers(vcpu, entry)?,
        Entry::Firmware(entry) if id == 0 => cpu::pvh_registers(vcpu, entry)?,
        Entry::Firmware(_) | Entry::Later => {}
    }
    cpu::local_interrupts(vcpu)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// On KVM: a first processor that holds an NMI injected (one a state
    /// carried, whose delivery a save's exit cut short) is told by it alone:
    /// `tell_module_once` queues no second NMI behind it, where the plain
    /// tell would. One that holds none is sent one.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_first_processor_holding_an_nmi_is_sent_no_second() {
        let kvm = kvm_ioctls::Kvm::new().expect("KVM");
        let made = || {
            let vm = kvm.create_vm().expect("a VM");
            create(&vm, crate::fitting::InterruptController::GicV3, 1)
                .expect("its interrupt chips");
            let vcpu = vm.create_vcpu(0).expect("processor 0");
            // Its local APIC enabled, as a guest enables it (the spurious
            // vector register's bit 8): KVM routes no message to one that
            // is not.
            let mut lapic = vcpu.get_lapic().expect("its local APIC");
            let svr = &mut lapic.regs[0xf0..0xf4];
            svr[1] = (svr[1] as u8 | 1) as _;
            vcpu.set_lapic(&lapic).expect("KVM takes it");
            (vm, vcpu)
        };
        let queued = |vcpu: &VcpuFd| vcpu.get_vcpu_events().expect("its events").nmi.pending;
        let holding = |vcpu: &VcpuFd| {
            let mut events = vcpu.get_vcpu_events().expect("its events");
            events.nmi.injected = 1;
            events.nmi.masked = 0;
            vcpu.set_vcpu_events(&events).expect("KVM takes them");
        };
        let (vm, vcpu) = made();
        holding(&vcpu);
        tell_module_once(&vm, Some(&vcpu)).expect("told");
        assert_eq!(queued(&vcpu), 0, "no second NMI behind the one it holds");
        let (vm, vcpu) = made();
        holding(&vcpu);
        tell_module(&vm).expect("told");
        assert_eq!(queued(&vcpu), 1, "the plain tell queues a second");
        let (vm, vcpu) = made();
        tell_module_once(&vm, Some(&vcpu)).expect("told");
        assert_eq!(queued(&vcpu), 1, "one holding none is sent one");
    }

    #[test]
    fn memory_that_ends_between_two_gib_is_followed_by_a_window() {
        assert_eq!(windows(1 << 30, Room::none(1)).len(), 2);
        let size = (7 << 29) + (1 << 28);
        let top = layout::HIGH + size - layout::LOW_END;
        assert!(windows(size, Room::none(1)).contains(&(top, layout::above(size) - top)));
    }
}
