#![cfg_attr(not(target_arch = "aarch64"), allow(dead_code))]

mod abort;
mod clock;
mod fdt;
mod image;
mod layout;
mod shown;
mod tree;

#[cfg(target_arch = "aarch64")]
mod boot;
#[cfg(target_arch = "aarch64")]
mod cpu;
#[cfg(target_arch = "aarch64")]
mod gic;
#[cfg(target_arch = "aarch64")]
mod gic_v2;
#[cfg(target_arch = "aarch64")]
mod psci;
#[cfg(all(target_arch = "aarch64", feature = "testing"))]
pub use psci::testing;
#[cfg(target_arch = "aarch64")]
mod state;
#[cfg(target_arch = "aarch64")]
mod v2m;

#[cfg(target_arch = "aarch64")]
pub use machine::*;

#[cfg(target_arch = "aarch64")]
mod machine {
    use std::sync::{Arc, Mutex};

    use kvm_bindings::{
        KVM_ARM_IRQ_TYPE_SHIFT, KVM_ARM_IRQ_TYPE_SPI, KVM_IRQ_ROUTING_IRQCHIP, KVM_IRQ_ROUTING_MSI,
        KVM_MSI_VALID_DEVID, kvm_irq_routing_entry,
    };
    use kvm_ioctls::{Kvm, VcpuFd, VmFd};
    use tokio::sync::mpsc::UnboundedSender;
    use vm_memory::GuestMemoryMmap;

    pub use super::abort::{Abort, judge};
    pub use super::layout::{COMEBACK, GENERATION, Stretch, ram};
    pub use super::psci::Psci;
    pub use super::shown::{NotShown, Shown};
    pub use super::state::{
        Host, Still, chips_early, clock_again, clock_set_again, follow, follow_clock, msrs_carried,
        msrs_here, processor_as, restore_chips, restore_processor, run_on, save_chips,
        save_processor, shown_here, shown_saved, still,
    };
    use super::{boot as loading, cpu, gic, gic_v2, layout, psci, v2m};
    use crate::fitting::{Boot, InterruptController};
    use crate::vm::bus::{Bus, Shared};
    use crate::vm::hotplug::{Event, Hotplug};
    use crate::vm::pci::{self, Root, Window};
    use crate::vm::{Ending, Room};

    pub const ARCHITECTURE: crate::proto::saved::Architecture =
        crate::proto::saved::Architecture::Arm64;

    pub const PINS: u32 = gic::LINES;

    /// A machine with nothing but its interrupt controller and one
    /// processor (KVM takes no irqfd before its GIC is set up), for tests
    /// that make devices against KVM.
    #[cfg(test)]
    pub fn machine_for_tests() -> VmFd {
        let vm = Kvm::new().expect("KVM").create_vm().expect("a VM");
        let irqchip = create(&vm, InterruptController::GicV3, 1).expect("a GICv3");
        let vcpu = vm.create_vcpu(0).expect("a processor");
        ready(&vm, &irqchip, &[vcpu]).expect("the GICv3 set up");
        vm
    }
    pub const PROCESSORS_FIRST: bool = true;
    /// A running machine is not told of a device plugged in or taken away
    /// yet: plug and unplug are refused while it runs (NoPlugThere).
    pub const PLUGS: bool = false;
    /// Changes of the slots are told on the guest module's line, and a
    /// device not given up in time is kept (the unplug refused): a virtio
    /// device pulled while its remove runs can hang the driver.
    pub const SLOTS_INTERRUPT: u32 = COMEBACK_INTERRUPT;
    pub const TAKES_AWAY: bool = false;
    const _: () = assert!(layout::HOTPLUG_SIZE == crate::vm::hotplug::SIZE);
    /// A restored machine's GIC and ITS are set back before its devices take
    /// their message routes and their backends their call fds: an MSI the
    /// ITS cannot yet translate is lost (arm-vgic-its.rst, ITS Restore
    /// Sequence: irqfds last).
    pub const CHIPS_BEFORE_DEVICES: bool = true;
    pub const SERIAL_INTERRUPT: u32 = layout::SERIAL_SPI;
    pub const EVENT_INTERRUPT: u32 = line(layout::EVENT_SPI);
    pub const HOTPLUG: u64 = layout::HOTPLUG;
    pub const PROCESSORS: u64 = layout::PROCESSORS;
    pub const COMEBACK_INTERRUPT: u32 = line(layout::COMEBACK_SPI);

    const fn line(spi: u32) -> u32 {
        (KVM_ARM_IRQ_TYPE_SPI << KVM_ARM_IRQ_TYPE_SHIFT) | (layout::FIRST_SPI + spi)
    }

    /// The route of line `pin`: SPI `pin` of the GIC (irqchip.pin + 32 is
    /// the SPI's id, Documentation/virt/kvm/api.rst, KVM_IRQFD).
    pub fn pin_route(pin: u32) -> kvm_irq_routing_entry {
        let mut entry = kvm_irq_routing_entry {
            gsi: pin,
            type_: KVM_IRQ_ROUTING_IRQCHIP,
            ..Default::default()
        };
        entry.u.irqchip.irqchip = 0;
        entry.u.irqchip.pin = pin;
        entry
    }

    /// The route of a message interrupt, which the ITS translates by the
    /// device that sends it.
    fn message_route(
        gsi: u32,
        low: u32,
        high: u32,
        data: u32,
        device: u32,
    ) -> kvm_irq_routing_entry {
        let mut entry = kvm_irq_routing_entry {
            gsi,
            type_: KVM_IRQ_ROUTING_MSI,
            flags: KVM_MSI_VALID_DEVID,
            ..Default::default()
        };
        entry.u.msi.address_lo = low;
        entry.u.msi.address_hi = high;
        entry.u.msi.data = data;
        entry.u.msi.__bindgen_anon_1.devid = device;
        entry
    }

    /// A machine's interrupt controller, chosen once when it is built: the
    /// one place the gic-v3 and the gic-v2 paths meet. The gic-v3 arm is
    /// the GICv3 and its ITS as every arm64 machine had before.
    pub enum Irqchip {
        V3(gic::V3),
        V2(gic_v2::V2),
    }

    /// How a machine's message interrupts are routed, by its controller.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub enum Messages {
        #[default]
        V3,
        V2,
    }

    impl Messages {
        /// The route of a vector the machine set to this message, or none
        /// while the message raises nothing.
        pub fn route(
            self,
            gsi: u32,
            low: u32,
            high: u32,
            data: u32,
            device: u32,
        ) -> Option<kvm_irq_routing_entry> {
            match self {
                Self::V3 => Some(message_route(gsi, low, high, data, device)),
                Self::V2 => gic_v2::route(gsi, low, high, data),
            }
        }

        /// How many message interrupts the machine's devices may have, when
        /// bounded: on a gic-v2 one SPI of the frame each.
        pub fn most(self) -> Option<u32> {
            match self {
                Self::V3 => None,
                Self::V2 => Some(v2m::COUNT),
            }
        }
    }

    impl Irqchip {
        pub fn messages(&self) -> Messages {
            match self {
                Self::V3(_) => Messages::V3,
                Self::V2(_) => Messages::V2,
            }
        }

        pub fn controller(&self) -> InterruptController {
            match self {
                Self::V3(_) => InterruptController::GicV3,
                Self::V2(_) => InterruptController::GicV2,
            }
        }
    }

    /// Every interrupt controller this host's KVM gives a machine, asked by
    /// KVM_CREATE_DEVICE in test of a new VM (virt/kvm/kvm_main.c: the test
    /// looks the device type up and makes nothing): gic-v3 when it makes a
    /// GICv3 and its ITS, gic-v2 when it makes a GICv2.
    pub fn controllers() -> Vec<InterruptController> {
        static FOUND: std::sync::OnceLock<Vec<InterruptController>> = std::sync::OnceLock::new();
        FOUND
            .get_or_init(|| {
                let made = |kinds: &[u32]| -> bool {
                    let Ok(vm) = Kvm::new().and_then(|kvm| kvm.create_vm()) else {
                        return false;
                    };
                    kinds.iter().all(|kind| {
                        let mut device = kvm_bindings::kvm_create_device {
                            type_: *kind,
                            fd: 0,
                            flags: kvm_bindings::KVM_CREATE_DEVICE_TEST,
                        };
                        // A device asked for in test is not made and has no
                        // descriptor: the kernel leaves `fd` as given (0), and
                        // the wrapper kvm-ioctls returns would close stdin when
                        // dropped, so it is forgotten, never dropped.
                        vm.create_device(&mut device).map(std::mem::forget).is_ok()
                    })
                };
                let mut found = Vec::new();
                if made(&[
                    kvm_bindings::kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V3,
                    kvm_bindings::kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_ITS,
                ]) {
                    found.push(InterruptController::GicV3);
                }
                if made(&[kvm_bindings::kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V2]) {
                    found.push(InterruptController::GicV2);
                }
                found
            })
            .clone()
    }

    /// Asks KVM to hand the vmm a data abort it has no syndrome for (abort.rs)
    /// rather than fail KVM_RUN with ENOSYS: whether it does. A KVM without
    /// KVM_CAP_ARM_NISV_TO_USER is left as it is.
    pub fn aborts_to_vmm(vm: &VmFd) -> bool {
        let cap = kvm_bindings::KVM_CAP_ARM_NISV_TO_USER;
        vm.check_extension_raw(cap.into()) > 0
            && vm
                .enable_cap(&kvm_bindings::kvm_enable_cap {
                    cap,
                    ..Default::default()
                })
                .is_ok()
    }

    /// What a processor's KVM_EXIT_ARM_NISV is: cache maintenance on the
    /// read-only ranges is stepped over, and anything else gives the words the
    /// machine ends with.
    pub fn without_syndrome(
        vcpu: &mut VcpuFd,
        readonly: &[std::ops::Range<u64>],
    ) -> Result<(), String> {
        // SAFETY: KVM filled arm_nisv for the KVM_EXIT_ARM_NISV it returned.
        let nisv = unsafe { vcpu.get_kvm_run().__bindgen_anon_1.arm_nisv };
        match judge(nisv.esr_iss, nisv.fault_ipa, readonly) {
            Abort::Skipped => cpu::step(vcpu).map_err(|error| {
                format!(
                    "cannot step a processor over its cache maintenance at {:#x}: {error}",
                    nisv.fault_ipa
                )
            }),
            Abort::Ends(words) => Err(words),
        }
    }

    /// The machine's interrupt controller, for a machine built for `cpus`
    /// processors, its room included.
    pub fn create(vm: &VmFd, controller: InterruptController, cpus: u8) -> anyhow::Result<Irqchip> {
        let irqchip = match controller {
            InterruptController::GicV3 => Irqchip::V3(gic::create(vm)?),
            InterruptController::GicV2 => Irqchip::V2(gic_v2::create(vm, cpus)?),
        };
        psci::forward(vm)?;
        Ok(irqchip)
    }

    /// Writes the processors the machine is given into the comeback page,
    /// at once unless the build is deferred (a vmm built ahead writes nothing
    /// into the machine's memory before its state comes: `given` writes it
    /// then), and tells it of each change: a machine carried on in the middle
    /// of a resize is told the set this vmm holds, and ends at it.
    pub fn watch(
        presence: &crate::vm::processors::Presence,
        memory: &GuestMemoryMmap,
        vm: &Arc<VmFd>,
        now: bool,
    ) {
        if now {
            given(presence, memory);
        }
        let (memory, vm) = (memory.clone(), vm.clone());
        presence.watch(Box::new(move |given| psci::tell(&memory, &vm, given)));
    }

    /// Writes the processors the machine is given into the comeback page.
    pub fn given(presence: &crate::vm::processors::Presence, memory: &GuestMemoryMmap) {
        if let Err(error) = psci::write(memory, &presence.given_all()) {
            tracing::warn!(%error, "cannot tell the machine which processors it has");
        }
    }

    pub fn ready(vm: &VmFd, irqchip: &Irqchip, vcpus: &[VcpuFd]) -> anyhow::Result<()> {
        for (id, vcpu) in vcpus.iter().enumerate() {
            cpu::init(vm, vcpu, id == 0)?;
        }
        let cpus = u8::try_from(vcpus.len())?;
        match irqchip {
            Irqchip::V3(gic) => gic::ready(gic, cpus),
            Irqchip::V2(gic) => gic_v2::ready(gic, cpus),
        }
    }

    pub use super::clock::{Clock, Timer};

    /// Tells a machine carried on: its generation changed, and, when it was
    /// started by kernel and its guest module is there to take it (`module`),
    /// the module, on its line. A machine with no module is told nothing more.
    pub fn tell(
        vm: &VmFd,
        hotplug: &Hotplug,
        how: &Boot,
        module: bool,
        _first: Option<&kvm_ioctls::VcpuFd>,
    ) -> anyhow::Result<()> {
        hotplug.raise(Event::Generation)?;
        if let Boot::Kernel { .. } = how
            && module
        {
            tell_module(vm)?;
        }
        Ok(())
    }

    /// The module is told on its line, never by an NMI: nothing a state
    /// carries makes it told twice.
    pub fn tell_module_once(vm: &VmFd, _first: Option<&kvm_ioctls::VcpuFd>) -> anyhow::Result<()> {
        tell_module(vm)
    }

    pub fn tell_module(vm: &VmFd) -> anyhow::Result<()> {
        vm.set_irq_line(COMEBACK_INTERRUPT, true)?;
        vm.set_irq_line(COMEBACK_INTERRUPT, false)?;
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

    pub fn host_bridge(_how: &Boot) -> Option<pci::Identity> {
        None
    }

    pub fn assets(size: u64, room: Room) -> u64 {
        layout::assets(size, room.memory)
    }

    pub fn growth(size: u64) -> u64 {
        layout::above(size)
    }

    /// The bits of address a VM of this host has: kvm-ioctls makes it with
    /// the host's IPA limit when KVM says one (KVM_CAP_ARM_VM_IPA_SIZE), else
    /// with KVM's default.
    pub fn address_bits(kvm: &Kvm) -> u32 {
        u32::try_from(kvm.get_host_ipa_limit())
            .ok()
            .filter(|bits| *bits > 0)
            .unwrap_or(layout::DEFAULT_ADDRESS_BITS)
    }

    /// Whether a machine of `size` with `room` to grow and assets of `assets`
    /// bytes fits `bits` of addresses: refused in words when its last address
    /// (its assets', or its 64-bit window's) is past them.
    pub fn fits(bits: u32, size: u64, room: Room, assets: u64) -> anyhow::Result<()> {
        let end = layout::assets(size, room.memory) + assets;
        let most = 1_u64 << bits;
        anyhow::ensure!(
            end <= most,
            "a machine of {} GiB with room for {} GiB more, its devices' window and its assets reach {} GiB of addresses: it does not fit this host's {} bits of addresses ({} GiB)",
            size >> 30,
            room.memory >> 30,
            end.div_ceil(1 << 30),
            bits,
            most >> 30
        );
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
        _ports: &mut Bus,
        memory: &mut Bus,
        windows: &[(u64, u64)],
        serial: Shared,
        root: &Arc<Mutex<Root>>,
        clock: Arc<Mutex<Clock>>,
        _endings: &UnboundedSender<Ending>,
        irqchip: &Irqchip,
        vm: &Arc<VmFd>,
    ) {
        if let Irqchip::V2(_) = irqchip {
            memory.insert(
                layout::GIC_V2M,
                layout::GIC_V2M_SIZE,
                Arc::new(Mutex::new(v2m::Frame::new(vm.clone()))),
            );
        }
        memory.insert(layout::SERIAL, 8, serial);
        memory.insert(layout::CLOCK, layout::CLOCK_SIZE, clock);
        let (ecam, _) = pci::devices(root);
        memory.insert(layout::ECAM, layout::ECAM_SIZE, ecam);
        for (base, length) in windows.iter().copied() {
            memory.insert(
                base,
                length,
                Arc::new(Mutex::new(Window {
                    root: root.clone(),
                    base,
                })),
            );
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Entry {
        Kernel { entry: u64, tree: u64 },
        Later,
    }

    pub fn firmware_devices(
        _ports: &mut Bus,
        _how: &Boot,
        _timer: &std::sync::Arc<std::sync::Mutex<super::clock::Timer>>,
    ) {
    }

    pub fn boot(
        memory: &GuestMemoryMmap,
        size: u64,
        cpus: u8,
        room: Room,
        how: &Boot,
        _machine: &str,
        irqchip: &Irqchip,
    ) -> anyhow::Result<Entry> {
        match how {
            Boot::Kernel {
                kernel,
                command_line,
                initramfs,
            } => {
                let given: Vec<bool> = (0..room.cpus).map(|id| id < cpus).collect();
                psci::write(memory, &given)?;
                let loaded = loading::load(
                    memory,
                    size,
                    room.cpus,
                    &windows(size, room),
                    &loading::Kernel {
                        kernel,
                        command_line,
                        initramfs: initramfs.as_ref(),
                    },
                    irqchip.controller(),
                )?;
                Ok(Entry::Kernel {
                    entry: loaded.entry,
                    tree: loaded.tree,
                })
            }
            Boot::Firmware { .. } => {
                anyhow::bail!("a machine started by firmware runs on x86-64 alone")
            }
        }
    }

    pub fn processor(
        _kvm: &Kvm,
        vcpu: &VcpuFd,
        id: u8,
        _count: u8,
        entry: Entry,
    ) -> anyhow::Result<()> {
        match entry {
            Entry::Kernel { entry, tree } if id == 0 => cpu::registers(vcpu, entry, tree),
            Entry::Kernel { .. } | Entry::Later => Ok(()),
        }
    }

    #[cfg(test)]
    mod fits_tests {
        use super::{Room, fits};

        const GIB: u64 = 1 << 30;

        #[test]
        fn a_machine_past_its_vm_s_addresses_is_refused_in_words() {
            let room = |memory| Room { cpus: 1, memory };
            assert!(fits(40, 16 * GIB, room(16 * GIB), GIB).is_ok());
            assert!(fits(48, 800 * GIB, room(200 * GIB), 0).is_ok());
            let refused = fits(40, 800 * GIB, room(200 * GIB), 0).expect_err("past 1 TiB");
            assert_eq!(
                refused.to_string(),
                "a machine of 800 GiB with room for 200 GiB more, its devices' window and its assets reach 1066 GiB of addresses: it does not fit this host's 40 bits of addresses (1024 GiB)"
            );
        }
    }
}
