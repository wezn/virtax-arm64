//! The kernel's vGICv3 and its ITS (Documentation/virt/kvm/devices/
//! arm-vgic-v3.rst and arm-vgic-its.rst): made before the processors, set
//! up once all of them exist.

use anyhow::Context;
use kvm_bindings::{
    KVM_DEV_ARM_VGIC_CTRL_INIT, KVM_DEV_ARM_VGIC_GRP_ADDR, KVM_DEV_ARM_VGIC_GRP_CTRL,
    KVM_DEV_ARM_VGIC_GRP_NR_IRQS, KVM_VGIC_ITS_ADDR_TYPE, KVM_VGIC_V3_ADDR_TYPE_DIST,
    KVM_VGIC_V3_ADDR_TYPE_REDIST, kvm_create_device, kvm_device_attr,
    kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_ITS, kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V3,
};
use kvm_ioctls::{Cap, DeviceFd, VmFd};

use super::layout;

pub const LINES: u32 = 32;

pub struct V3 {
    pub(super) gic: DeviceFd,
    pub(super) its: DeviceFd,
    pub(super) cpus: std::sync::OnceLock<u8>,
}

fn device(vm: &VmFd, kind: u32, what: &str) -> anyhow::Result<DeviceFd> {
    let mut device = kvm_create_device {
        type_: kind,
        fd: 0,
        flags: 0,
    };
    vm.create_device(&mut device)
        .with_context(|| format!("this host's KVM cannot make a {what}"))
}

pub(super) fn set(device: &DeviceFd, group: u32, attr: u64, value: u64) -> anyhow::Result<()> {
    device.set_device_attr(&kvm_device_attr {
        flags: 0,
        group,
        attr,
        addr: value,
    })?;
    Ok(())
}

fn at(device: &DeviceFd, kind: u32, address: &u64) -> anyhow::Result<()> {
    set(
        device,
        KVM_DEV_ARM_VGIC_GRP_ADDR,
        u64::from(kind),
        std::ptr::from_ref(address) as u64,
    )
}

pub fn create(vm: &VmFd) -> anyhow::Result<V3> {
    let gic = device(vm, kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_V3, "GICv3")?;
    at(&gic, KVM_VGIC_V3_ADDR_TYPE_DIST, &layout::GIC_DISTRIBUTOR)?;
    at(
        &gic,
        KVM_VGIC_V3_ADDR_TYPE_REDIST,
        &layout::GIC_REDISTRIBUTORS,
    )?;
    let lines = layout::FIRST_SPI + LINES;
    set(
        &gic,
        KVM_DEV_ARM_VGIC_GRP_NR_IRQS,
        0,
        std::ptr::from_ref(&lines) as u64,
    )?;
    let its = device(vm, kvm_device_type_KVM_DEV_TYPE_ARM_VGIC_ITS, "GICv3 ITS")?;
    at(&its, KVM_VGIC_ITS_ADDR_TYPE, &layout::GIC_ITS)?;
    anyhow::ensure!(
        vm.check_extension(Cap::MsiDevid),
        "this host's KVM cannot route a message interrupt by its device (KVM_CAP_MSI_DEVID)"
    );
    Ok(V3 {
        gic,
        its,
        cpus: std::sync::OnceLock::new(),
    })
}

pub fn ready(irqchip: &V3, cpus: u8) -> anyhow::Result<()> {
    let _ = irqchip.cpus.set(cpus);
    set(
        &irqchip.gic,
        KVM_DEV_ARM_VGIC_GRP_CTRL,
        u64::from(KVM_DEV_ARM_VGIC_CTRL_INIT),
        0,
    )
    .context("cannot set up the GICv3")?;
    set(
        &irqchip.its,
        KVM_DEV_ARM_VGIC_GRP_CTRL,
        u64::from(KVM_DEV_ARM_VGIC_CTRL_INIT),
        0,
    )
    .context("cannot set up the GICv3's ITS")
}

/// Where the vGICv3's and the ITS's state is read and set back, in the order
/// Documentation/virt/kvm/devices/arm-vgic-v3.rst and arm-vgic-its.rst ask:
/// GICD_IIDR first, a redistributor's LPI tables before its GICR_CTLR, and
/// the ITS's GITS_CBASER first and GITS_CTLR last, after its tables.
pub(super) mod saved {
    use kvm_bindings::{
        KVM_DEV_ARM_ITS_RESTORE_TABLES, KVM_DEV_ARM_ITS_SAVE_TABLES,
        KVM_DEV_ARM_VGIC_GRP_CPU_SYSREGS, KVM_DEV_ARM_VGIC_GRP_CTRL,
        KVM_DEV_ARM_VGIC_GRP_DIST_REGS, KVM_DEV_ARM_VGIC_GRP_ITS_REGS,
        KVM_DEV_ARM_VGIC_GRP_REDIST_REGS, KVM_DEV_ARM_VGIC_SAVE_PENDING_TABLES, kvm_device_attr,
    };
    use kvm_ioctls::DeviceFd;

    use super::super::{layout, tree};
    use super::{LINES, V3, set};
    use crate::proto::saved::{GicDevice, GicRegister};

    const ITS_CONTROL: u64 = 0x0;
    const SGI: u64 = 0x1_0000;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Place {
        pub device: GicDevice,
        pub group: u32,
        pub attribute: u64,
        pub wide: bool,
        /// An active-priority register past the first, which a host with
        /// fewer priority bits lacks (KVM answers EINVAL for it).
        pub optional: bool,
    }

    fn distributor(offset: u64) -> Place {
        Place {
            device: GicDevice::Distributor,
            group: KVM_DEV_ARM_VGIC_GRP_DIST_REGS,
            attribute: offset,
            wide: false,
            optional: false,
        }
    }

    fn mpidr(id: u8) -> u64 {
        u64::from(tree::affinity(id)) << 32
    }

    fn redistributor(id: u8, offset: u64) -> Place {
        Place {
            device: GicDevice::Distributor,
            group: KVM_DEV_ARM_VGIC_GRP_REDIST_REGS,
            attribute: mpidr(id) | offset,
            wide: false,
            optional: false,
        }
    }

    const fn register(op1: u64, crn: u64, crm: u64, op2: u64) -> u64 {
        (3 << 14) | (op1 << 11) | (crn << 7) | (crm << 3) | op2
    }

    const ICC_SRE: u64 = register(0, 12, 12, 5);
    const ICC_CTLR: u64 = register(0, 12, 12, 4);
    const ICC_IGRPEN0: u64 = register(0, 12, 12, 6);
    const ICC_IGRPEN1: u64 = register(0, 12, 12, 7);
    const ICC_PMR: u64 = register(0, 4, 6, 0);
    const ICC_BPR0: u64 = register(0, 12, 8, 3);
    const ICC_BPR1: u64 = register(0, 12, 12, 3);
    const AP0R1: u64 = register(0, 12, 8, 5);
    const AP0R2: u64 = register(0, 12, 8, 6);
    const AP0R3: u64 = register(0, 12, 8, 7);
    const AP1R1: u64 = register(0, 12, 9, 1);
    const AP1R2: u64 = register(0, 12, 9, 2);
    const AP1R3: u64 = register(0, 12, 9, 3);

    fn interface(id: u8, instruction: u64) -> Place {
        Place {
            device: GicDevice::Distributor,
            group: KVM_DEV_ARM_VGIC_GRP_CPU_SYSREGS,
            attribute: mpidr(id) | instruction,
            wide: true,
            optional: [AP0R1, AP0R2, AP0R3, AP1R1, AP1R2, AP1R3].contains(&instruction),
        }
    }

    fn translation(offset: u64) -> Place {
        Place {
            device: GicDevice::Translation,
            group: KVM_DEV_ARM_VGIC_GRP_ITS_REGS,
            attribute: offset,
            wide: true,
            optional: false,
        }
    }

    fn words(at: u64, count: u64) -> impl Iterator<Item = u64> {
        (0..count).map(move |word| at + word * 4)
    }

    /// Every register of a machine with `cpus` processors, in the order it is
    /// set back. The processors' interface registers that a host may lack (the
    /// active priorities past the first) are tried and kept only when read.
    pub fn places(cpus: u8) -> Vec<Place> {
        let spis = u64::from(LINES);
        let first = u64::from(layout::FIRST_SPI);
        let mut places = vec![distributor(0x0008)];
        let bitmaps = [0x0080, 0x0d00, 0x0100, 0x0200, 0x0300];
        places.extend(words(0x0c00 + first / 4, spis / 16).map(distributor));
        places.extend(words(0x0400 + first, spis / 4).map(distributor));
        places.extend(
            (first..first + spis)
                .flat_map(|id| [0x6000 + id * 8, 0x6000 + id * 8 + 4])
                .map(distributor),
        );
        for bitmap in bitmaps {
            places.extend(words(bitmap + first / 8, spis / 32).map(distributor));
        }
        places.push(distributor(0x0000));
        for id in 0..cpus {
            let frame = |offset| redistributor(id, offset);
            places.extend([0x70, 0x74, 0x78, 0x7c].map(frame));
            places.extend([SGI + 0x0c00, SGI + 0x0c04].map(frame));
            places.extend(words(SGI + 0x0400, 8).map(frame));
            places.extend(
                [
                    SGI + 0x0080,
                    SGI + 0x0d00,
                    SGI + 0x0100,
                    SGI + 0x0200,
                    SGI + 0x0300,
                ]
                .map(frame),
            );
            places.push(frame(0x0000));
            let ap0 = (0..4).map(|n| register(0, 12, 8, 4 + n));
            let ap1 = (0..4).map(|n| register(0, 12, 9, n));
            places.extend(
                [
                    ICC_SRE,
                    ICC_CTLR,
                    ICC_IGRPEN0,
                    ICC_IGRPEN1,
                    ICC_PMR,
                    ICC_BPR0,
                    ICC_BPR1,
                ]
                .into_iter()
                .chain(ap0)
                .chain(ap1)
                .map(|instruction| interface(id, instruction)),
            );
        }
        places.extend(
            [0x0080, 0x0090, 0x0088, 0x0004]
                .into_iter()
                .chain((0..8).map(|n| 0x0100 + n * 8))
                .chain([ITS_CONTROL])
                .map(translation),
        );
        places
    }

    fn device(irqchip: &V3, which: GicDevice) -> &DeviceFd {
        match which {
            GicDevice::Distributor => &irqchip.gic,
            GicDevice::Translation => &irqchip.its,
        }
    }

    fn read(device: &DeviceFd, place: &Place) -> anyhow::Result<Option<u64>> {
        let mut wide = 0u64;
        let mut narrow = 0u32;
        let addr = match place.wide {
            true => std::ptr::from_mut(&mut wide) as u64,
            false => std::ptr::from_mut(&mut narrow) as u64,
        };
        let mut attribute = kvm_device_attr {
            flags: 0,
            group: place.group,
            attr: place.attribute,
            addr,
        };
        // SAFETY: addr points at a value of the width the group reads, which
        // outlives the call.
        match unsafe { device.get_device_attr(&mut attribute) } {
            Ok(()) => Ok(Some(match place.wide {
                true => wide,
                false => u64::from(narrow),
            })),
            Err(error) if error.errno() == libc::ENXIO => Ok(None),
            Err(error) if place.optional && error.errno() == libc::EINVAL => Ok(None),
            Err(error) => Err(anyhow::Error::from(error).context(format!(
                "cannot read the GIC's register {:#x} of group {}",
                place.attribute, place.group
            ))),
        }
    }

    fn control(device: &DeviceFd, what: u32) -> anyhow::Result<()> {
        set(device, KVM_DEV_ARM_VGIC_GRP_CTRL, u64::from(what), 0)
    }

    pub fn save(irqchip: &V3, cpus: u8) -> anyhow::Result<Vec<GicRegister>> {
        control(&irqchip.its, KVM_DEV_ARM_ITS_SAVE_TABLES).map_err(|error| {
            error.context("cannot write the ITS's tables into the machine's memory")
        })?;
        control(&irqchip.gic, KVM_DEV_ARM_VGIC_SAVE_PENDING_TABLES).map_err(|error| {
            error.context("cannot write the pending interrupts into the machine's memory")
        })?;
        let mut saved = Vec::new();
        for place in places(cpus) {
            if let Some(value) = read(device(irqchip, place.device), &place)? {
                saved.push(GicRegister {
                    device: place.device.into(),
                    group: place.group,
                    attribute: place.attribute,
                    value,
                });
            }
        }
        Ok(saved)
    }

    pub fn restore(irqchip: &V3, saved: &[GicRegister]) -> anyhow::Result<()> {
        anyhow::ensure!(
            saved.iter().any(
                |register| register.device == i32::from(GicDevice::Translation)
                    && register.attribute == ITS_CONTROL
            ),
            "the state has no GITS_CTLR, so the ITS's tables cannot be read back"
        );
        for register in saved {
            let which = GicDevice::try_from(register.device)
                .map_err(|_| anyhow::anyhow!("the state names an unknown part of the GIC"))?;
            let fd = device(irqchip, which);
            if which == GicDevice::Translation && register.attribute == ITS_CONTROL {
                control(fd, KVM_DEV_ARM_ITS_RESTORE_TABLES)
                    .map_err(|error| error.context("cannot read the ITS's tables back"))?;
            }
            let wide = matches!(
                register.group,
                KVM_DEV_ARM_VGIC_GRP_CPU_SYSREGS | KVM_DEV_ARM_VGIC_GRP_ITS_REGS
            );
            let narrow = u32::try_from(register.value).unwrap_or(u32::MAX);
            let addr = match wide {
                true => std::ptr::from_ref(&register.value) as u64,
                false => std::ptr::from_ref(&narrow) as u64,
            };
            set(fd, register.group, register.attribute, addr).map_err(|error| {
                error.context(format!(
                    "cannot set back the GIC's register {:#x} of group {}",
                    register.attribute, register.group
                ))
            })?;
        }
        Ok(())
    }
}
