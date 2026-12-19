//! The kernel's vGICv2, the gic-v2 path (Documentation/virt/kvm/devices/
//! arm-vgic.rst): a distributor and a CPU interface, no ITS. Made before the
//! processors, of at most VGIC_V2_MAX_CPUS (8, include/kvm/arm_vgic.h), set
//! up once all of them exist. Its devices' message interrupts are SPIs given
//! by the GICv2m frame (v2m), each vector's irqfd routed to its SPI.

use anyhow::Context;
use kvm_bindings::{
    KVM_DEV_ARM_VGIC_CTRL_INIT, KVM_DEV_ARM_VGIC_GRP_CTRL, KVM_DEV_ARM_VGIC_GRP_NR_IRQS,
    KVM_IRQ_ROUTING_IRQCHIP, KVM_VGIC_V2_ADDR_TYPE_CPU, KVM_VGIC_V2_ADDR_TYPE_DIST,
    kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V2, kvm_irq_routing_entry,
};
use kvm_ioctls::{DeviceFd, VmFd};

use super::gic::set;
use super::{layout, v2m};

/// A GICv2 has at most this many processors.
pub const MOST_PROCESSORS: u8 = 8;
/// Every interrupt the GIC has (layout::GIC_V2_INTERRUPTS).
pub const INTERRUPTS: u32 = layout::GIC_V2_INTERRUPTS;

pub struct V2 {
    pub(super) gic: DeviceFd,
    pub(super) cpus: std::sync::OnceLock<u8>,
}

/// A GICv2 for a machine built for `cpus` processors, its room for more
/// included: refused in words above 8, before any processor is made.
pub fn create(vm: &VmFd, cpus: u8) -> anyhow::Result<V2> {
    anyhow::ensure!(
        cpus <= MOST_PROCESSORS,
        "a machine with a gic-v2 has at most {MOST_PROCESSORS} processors, its room for more included; this one is built for {cpus}"
    );
    let mut device = kvm_bindings::kvm_create_device {
        type_: kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V2,
        fd: 0,
        flags: 0,
    };
    let gic = vm
        .create_device(&mut device)
        .context("this host's KVM cannot make a GICv2")?;
    at(&gic, KVM_VGIC_V2_ADDR_TYPE_DIST, &layout::GIC_DISTRIBUTOR)
        .context("cannot place the GICv2's distributor")?;
    at(&gic, KVM_VGIC_V2_ADDR_TYPE_CPU, &layout::GIC_V2_CPU)
        .context("cannot place the GICv2's CPU interface")?;
    set(
        &gic,
        KVM_DEV_ARM_VGIC_GRP_NR_IRQS,
        0,
        std::ptr::from_ref(&INTERRUPTS) as u64,
    )
    .with_context(|| format!("cannot give the GICv2 {INTERRUPTS} interrupts"))?;
    Ok(V2 {
        gic,
        cpus: std::sync::OnceLock::new(),
    })
}

fn at(device: &DeviceFd, kind: u32, address: &u64) -> anyhow::Result<()> {
    set(
        device,
        kvm_bindings::KVM_DEV_ARM_VGIC_GRP_ADDR,
        u64::from(kind),
        std::ptr::from_ref(address) as u64,
    )
}

/// Sets the GIC up once every processor exists (CTRL_INIT is -ENODEV with
/// none online, arm-vgic.rst).
pub fn ready(irqchip: &V2, cpus: u8) -> anyhow::Result<()> {
    let _ = irqchip.cpus.set(cpus);
    set(
        &irqchip.gic,
        KVM_DEV_ARM_VGIC_GRP_CTRL,
        u64::from(KVM_DEV_ARM_VGIC_CTRL_INIT),
        0,
    )
    .context("cannot set up the GICv2")
}

/// Where a machine's message to the frame lands: an SPI's number written
/// to MSI_SETSPI_NS (irq-gic-v2m.c composes address and data so).
const DOORBELL: u64 = layout::GIC_V2M + v2m::MSI_SETSPI_NS;

/// The route of a vector whose message the machine set to `low`, `high` and
/// `data`: the SPI the data names, as KVM routes an irqfd to an irqchip pin
/// (pin + 32 is the SPI, Documentation/virt/kvm/api.rst, KVM_IRQFD). None
/// for a message that is not to the frame or names an SPI it does not
/// give: that vector raises nothing until the machine sets it right.
pub fn route(gsi: u32, low: u32, high: u32, data: u32) -> Option<kvm_irq_routing_entry> {
    let address = (u64::from(high) << 32) | u64::from(low);
    if address != DOORBELL || !v2m::gives(data) {
        return None;
    }
    let mut entry = kvm_irq_routing_entry {
        gsi,
        type_: KVM_IRQ_ROUTING_IRQCHIP,
        ..Default::default()
    };
    entry.u.irqchip.irqchip = 0;
    entry.u.irqchip.pin = data - layout::FIRST_SPI;
    Some(entry)
}

/// Where the vGICv2's state is read and set back (arm-vgic.rst): GICD_IIDR
/// before any other register, of the distributor or a CPU interface, since
/// until it is set GICD_IGROUPR ignores what is written; then the
/// distributor's configuration, priorities and targets, its enables, the
/// pending and the active state, each SGI pending, and GICD_CTLR; then each
/// processor's CPU interface. A register banked per processor (the private
/// interrupts' words, the SGIs' pending) is read and set by its vcpu_index.
pub(super) mod saved {
    use anyhow::Context;
    use kvm_bindings::{
        KVM_DEV_ARM_VGIC_GRP_CPU_REGS, KVM_DEV_ARM_VGIC_GRP_DIST_REGS, kvm_device_attr,
    };

    use super::{INTERRUPTS, V2, set};
    use crate::proto::saved::{GicDevice, GicRegister};

    const IIDR: u64 = 0x008;
    const CTLR: u64 = 0x000;
    const GROUP: u64 = 0x080;
    const ENABLE: u64 = 0x100;
    const PENDING: u64 = 0x200;
    const ACTIVE: u64 = 0x300;
    const PRIORITY: u64 = 0x400;
    const TARGET: u64 = 0x800;
    const CONFIG: u64 = 0xc00;
    const SGI_PENDING: u64 = 0xf20;

    const CPU_CTLR: u64 = 0x00;
    const CPU_PMR: u64 = 0x04;
    const CPU_BPR: u64 = 0x08;
    const CPU_ABPR: u64 = 0x1c;
    const CPU_APR: u64 = 0xd0;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Place {
        pub group: u32,
        pub attribute: u64,
    }

    fn distributor(cpu: u8, offset: u64) -> Place {
        Place {
            group: KVM_DEV_ARM_VGIC_GRP_DIST_REGS,
            attribute: (u64::from(cpu) << 32) | offset,
        }
    }

    fn interface(cpu: u8, offset: u64) -> Place {
        Place {
            group: KVM_DEV_ARM_VGIC_GRP_CPU_REGS,
            attribute: (u64::from(cpu) << 32) | offset,
        }
    }

    /// The words of a register of `bits` bits an interrupt at `base`, and
    /// how many of them are the private interrupts' (banked).
    fn words(base: u64, bits: u64) -> (Vec<u64>, u64) {
        let per_word = 32 / bits;
        let count = u64::from(INTERRUPTS) / per_word;
        let private = 32 / per_word;
        ((0..count).map(|word| base + word * 4).collect(), private)
    }

    /// Every register of a machine with `cpus` processors, in the order it is
    /// set back.
    pub fn places(cpus: u8) -> Vec<Place> {
        let mut places = vec![distributor(0, IIDR)];
        for (base, bits) in [
            (GROUP, 1),
            (CONFIG, 2),
            (PRIORITY, 8),
            (TARGET, 8),
            (ENABLE, 1),
            (PENDING, 1),
            (ACTIVE, 1),
        ] {
            let (words, private) = words(base, bits);
            for (index, word) in words.into_iter().enumerate() {
                match (index as u64) < private {
                    true => places.extend((0..cpus).map(|cpu| distributor(cpu, word))),
                    false => places.push(distributor(0, word)),
                }
            }
        }
        for cpu in 0..cpus {
            places.extend((0..4).map(|word| distributor(cpu, SGI_PENDING + word * 4)));
        }
        places.push(distributor(0, CTLR));
        for cpu in 0..cpus {
            places.extend(
                [CPU_CTLR, CPU_PMR, CPU_BPR, CPU_ABPR]
                    .into_iter()
                    .chain((0..4).map(|word| CPU_APR + word * 4))
                    .map(|offset| interface(cpu, offset)),
            );
        }
        places
    }

    /// A register's value, or none for one this KVM does not read (-ENXIO,
    /// a register "not yet supported", arm-vgic.rst); any other failure is
    /// the save's.
    fn read(irqchip: &V2, place: &Place) -> anyhow::Result<Option<u64>> {
        let mut value = 0u32;
        let mut attribute = kvm_device_attr {
            flags: 0,
            group: place.group,
            attr: place.attribute,
            addr: std::ptr::from_mut(&mut value) as u64,
        };
        // SAFETY: addr points at a 32-bit value, the width of every vGICv2
        // register (arm-vgic.rst), which outlives the call.
        match unsafe { irqchip.gic.get_device_attr(&mut attribute) } {
            Ok(()) => Ok(Some(u64::from(value))),
            Err(error) if error.errno() == libc::ENXIO => Ok(None),
            Err(error) => Err(anyhow::Error::from(error).context(format!(
                "cannot read the GICv2's register {:#x} of group {}",
                place.attribute, place.group
            ))),
        }
    }

    /// Every register this KVM reads, in order: one it does not (-ENXIO) is
    /// left out and so not set back.
    pub fn save(irqchip: &V2, cpus: u8) -> anyhow::Result<Vec<GicRegister>> {
        let mut saved = Vec::new();
        let mut left_out = Vec::new();
        for place in places(cpus) {
            match read(irqchip, &place)? {
                Some(value) => saved.push(GicRegister {
                    device: GicDevice::Distributor.into(),
                    group: place.group,
                    attribute: place.attribute,
                    value,
                }),
                None => left_out.push(named(&place)),
            }
        }
        if !left_out.is_empty() {
            tracing::debug!(
                count = left_out.len(),
                registers = left_out.join(", "),
                "this KVM reads none of these GICv2 registers (ENXIO): they are left out of the state"
            );
        }
        Ok(saved)
    }

    /// A register as a person looks it up: its group, the processor whose
    /// bank it is, and its offset in the distributor or the CPU interface.
    fn named(place: &Place) -> String {
        let group = match place.group {
            KVM_DEV_ARM_VGIC_GRP_DIST_REGS => "GICD",
            KVM_DEV_ARM_VGIC_GRP_CPU_REGS => "GICC",
            _ => "?",
        };
        format!(
            "{group}+{:#x} of processor {}",
            place.attribute & 0xffff_ffff,
            place.attribute >> 32
        )
    }

    /// How many processors a saved GIC names: one past the highest
    /// vcpu_index of its banked and CPU-interface registers (attr bits 63:32).
    fn processors_named(saved: &[GicRegister]) -> u64 {
        saved
            .iter()
            .map(|register| (register.attribute >> 32) + 1)
            .max()
            .unwrap_or(0)
    }

    /// Sets the registers back, in the state's order, into a GIC made for at
    /// least the processors the state names: refused in words before any is
    /// set when the machine is built for fewer.
    pub fn restore(irqchip: &V2, saved: &[GicRegister]) -> anyhow::Result<()> {
        let cpus = *irqchip.cpus.get().context("the GIC was never set up")?;
        let named = processors_named(saved);
        anyhow::ensure!(
            named <= u64::from(cpus),
            "the state's GICv2 is of a machine with {named} processors, and this one is built for {cpus}: a state is set back only into a machine with room for every processor it names"
        );
        for register in saved {
            anyhow::ensure!(
                matches!(
                    register.group,
                    KVM_DEV_ARM_VGIC_GRP_DIST_REGS | KVM_DEV_ARM_VGIC_GRP_CPU_REGS
                ),
                "the state names a register of group {} a GICv2 does not have",
                register.group
            );
            let value = u32::try_from(register.value).unwrap_or(u32::MAX);
            set(
                &irqchip.gic,
                register.group,
                register.attribute,
                std::ptr::from_ref(&value) as u64,
            )
            .map_err(|error| {
                error.context(format!(
                    "cannot set back the GICv2's register {:#x} of group {}",
                    register.attribute, register.group
                ))
            })?;
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_register_left_out_is_named_by_its_group_offset_and_processor() {
            assert_eq!(
                named(&distributor(3, SGI_PENDING + 4)),
                "GICD+0xf24 of processor 3"
            );
            assert_eq!(named(&interface(1, CPU_APR)), "GICC+0xd0 of processor 1");
        }

        #[test]
        fn a_state_names_one_processor_past_its_highest_bank() {
            let register = |cpu: u64, offset: u64| GicRegister {
                device: GicDevice::Distributor.into(),
                group: KVM_DEV_ARM_VGIC_GRP_DIST_REGS,
                attribute: (cpu << 32) | offset,
                value: 0,
            };
            assert_eq!(processors_named(&[]), 0);
            assert_eq!(processors_named(&[register(0, 0)]), 1);
            assert_eq!(
                processors_named(&[register(0, 0x100), register(3, 0x100), register(1, 0x80)]),
                4
            );
            let named: Vec<_> = places(6)
                .into_iter()
                .map(|place| register(place.attribute >> 32, place.attribute & 0xffff_ffff))
                .collect();
            assert_eq!(processors_named(&named), 6, "every place of a GIC of 6");
        }

        #[test]
        fn iidr_comes_first_and_the_distributor_s_control_after_its_state() {
            let places = places(2);
            assert_eq!(places[0], distributor(0, IIDR));
            let control = places
                .iter()
                .position(|place| *place == distributor(0, CTLR))
                .unwrap();
            let last_distributor = places
                .iter()
                .rposition(|place| place.group == KVM_DEV_ARM_VGIC_GRP_DIST_REGS)
                .unwrap();
            assert_eq!(control, last_distributor);
            assert!(
                places[control + 1..]
                    .iter()
                    .all(|place| place.group == KVM_DEV_ARM_VGIC_GRP_CPU_REGS)
            );
        }

        #[test]
        fn each_processor_has_its_private_words_and_its_cpu_interface() {
            let places = places(2);
            for cpu in 0..2 {
                for private in [GROUP, ENABLE, PENDING, ACTIVE, PRIORITY, TARGET, CONFIG + 4] {
                    assert!(
                        places.contains(&distributor(cpu, private)),
                        "{private:#x} of {cpu}"
                    );
                }
                assert!(places.contains(&distributor(cpu, SGI_PENDING + 12)));
                assert!(places.contains(&interface(cpu, CPU_APR + 12)));
            }
            assert!(
                !places.contains(&distributor(1, GROUP + 4)),
                "an SPI's word is not banked"
            );
            let last = u64::from(INTERRUPTS) - 4;
            assert!(places.contains(&distributor(0, PRIORITY + last)));
            assert!(
                !places.contains(&distributor(0, PRIORITY + last + 4)),
                "no word past the GIC's last interrupt"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_to_the_frame_is_routed_to_the_spi_it_names() {
        let entry = route(70, DOORBELL as u32, 0, 64).unwrap();
        assert_eq!(entry.gsi, 70);
        assert_eq!(entry.type_, KVM_IRQ_ROUTING_IRQCHIP);
        // SAFETY: the entry was made as an irqchip route.
        assert_eq!(unsafe { entry.u.irqchip.pin }, 32);
        assert!(
            route(70, DOORBELL as u32, 0, 63).is_none(),
            "below the frame"
        );
        assert!(
            route(70, DOORBELL as u32, 0, 992).is_none(),
            "past the frame"
        );
        assert!(
            route(70, DOORBELL as u32 + 4, 0, 64).is_none(),
            "not the doorbell"
        );
        assert!(
            route(70, DOORBELL as u32, 1, 64).is_none(),
            "not the doorbell"
        );
    }
}
