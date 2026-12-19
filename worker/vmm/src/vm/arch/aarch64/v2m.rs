//! The GICv2m frame of a machine with a GICv2: KVM emulates none (no file
//! under arch/arm64/kvm names it), so the vmm does. The machine's kernel
//! reads the SPIs the frame gives from MSI_TYPER and has each device's
//! message write an SPI's number to MSI_SETSPI_NS (drivers/irqchip/
//! irq-gic-v2m.c). Our devices never write the frame: their message
//! interrupts are routed, vector by vector, to the SPI the machine gave
//! them (gic_v2::route). A write to the frame itself, as by a machine that
//! raises one by hand, is that SPI, raised and lowered as an edge.

use std::sync::Arc;

use kvm_bindings::{KVM_ARM_IRQ_TYPE_SHIFT, KVM_ARM_IRQ_TYPE_SPI};
use kvm_ioctls::VmFd;

use super::layout;
use crate::vm::bus::{Device, read_le, write_le};

pub const MSI_TYPER: u64 = 0x008;
pub const MSI_SETSPI_NS: u64 = 0x040;

pub const COUNT: u32 = layout::V2M_SPIS;

/// MSI_TYPER: the first SPI in bits 25:16 and the count in bits 9:0.
pub const fn typer() -> u32 {
    (layout::V2M_FIRST_SPI << 16) | layout::V2M_SPIS
}

pub use layout::v2m_gives as gives;

pub struct Frame {
    vm: Arc<VmFd>,
}

impl Frame {
    pub fn new(vm: Arc<VmFd>) -> Self {
        Self { vm }
    }
}

impl Device for Frame {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let value = match offset {
            MSI_TYPER => typer(),
            _ => 0,
        };
        write_le(data, u64::from(value));
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if offset != MSI_SETSPI_NS {
            return;
        }
        let Ok(spi) = u32::try_from(read_le(data) & 0x3ff) else {
            return;
        };
        if !gives(spi) {
            return;
        }
        let line = (KVM_ARM_IRQ_TYPE_SPI << KVM_ARM_IRQ_TYPE_SHIFT) | spi;
        for level in [true, false] {
            if let Err(error) = self.vm.set_irq_line(line, level) {
                tracing::warn!(%error, spi, "cannot raise an SPI the GICv2m frame was written");
            }
        }
    }
}
