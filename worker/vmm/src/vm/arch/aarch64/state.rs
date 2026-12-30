//! A machine's saved state on arm64: each processor's registers as
//! KVM_GET_REG_LIST names them, its power state and its pending exceptions
//! (a virtual SError), and the vGICv3's and the
//! ITS's registers (gic::saved). The counter is among the registers
//! (KVM_REG_ARM_TIMER_CNT), so a restored machine's clock goes on from where
//! it was saved.

use anyhow::Context;
use kvm_bindings::{
    KVM_REG_ARM64, KVM_REG_ARM64_SYSREG, KVM_REG_SIZE_MASK, KVM_REG_SIZE_SHIFT, KVM_REG_SIZE_U64,
    RegList, kvm_mp_state, kvm_vcpu_events,
};
use kvm_ioctls::{Kvm, VcpuFd, VmFd};

use super::cpu;
use super::machine::Irqchip;
use super::shown::{REGISTERS, Register, Shown};
use super::{gic, gic_v2};
use crate::proto::saved;

const EVENTS: usize = 16;

pub struct Host {
    shown: Shown,
}

impl Host {
    pub fn new(kvm: &Kvm) -> anyhow::Result<Self> {
        Ok(Self {
            shown: offered(kvm)?,
        })
    }
}

/// An arm64 processor has no MSRs: its state is its registers, which the ID
/// registers shown decide.
pub fn msrs_here() -> anyhow::Result<Vec<u32>> {
    Ok(Vec::new())
}

/// None on arm64.
pub fn msrs_carried() -> Vec<u32> {
    Vec::new()
}

fn identity(register: Register) -> u64 {
    let (op0, op1, crn, crm, op2) = register.encoding();
    KVM_REG_ARM64
        | KVM_REG_SIZE_U64
        | u64::from(KVM_REG_ARM64_SYSREG)
        | (op0 << 14)
        | (op1 << 11)
        | (crn << 7)
        | (crm << 3)
        | op2
}

/// What a processor of this host is given when it is made: every ID register
/// as KVM sets it for a new machine, which shows it all this host has.
fn offered(kvm: &Kvm) -> anyhow::Result<Shown> {
    static OFFERED: std::sync::OnceLock<Shown> = std::sync::OnceLock::new();
    if let Some(shown) = OFFERED.get() {
        return Ok(shown.clone());
    }
    let shown = read_offered(kvm)?;
    Ok(OFFERED.get_or_init(|| shown).clone())
}

fn read_offered(kvm: &Kvm) -> anyhow::Result<Shown> {
    let vm = kvm
        .create_vm()
        .context("cannot make a machine to read this host's processor")?;
    let vcpu = vm.create_vcpu(0)?;
    cpu::init(&vm, &vcpu, true)?;
    let mut values = Vec::new();
    for register in REGISTERS {
        let mut value = [0; 8];
        if vcpu.get_one_reg(identity(register), &mut value).is_ok() {
            values.push((register, u64::from_le_bytes(value)));
        }
    }
    Ok(Shown::of(values))
}

impl Shown {
    /// All this host can show a machine, as its KVM says.
    pub fn here() -> anyhow::Result<Self> {
        offered(&Kvm::new()?)
    }
}

fn shown_of(processor: &saved::Processor) -> Shown {
    Shown::of(REGISTERS.into_iter().filter_map(|register| {
        let id = identity(register);
        let saved = processor.registers.iter().find(|saved| saved.id == id)?;
        let bytes: [u8; 8] = saved.value.as_slice().try_into().ok()?;
        Some((register, u64::from_le_bytes(bytes)))
    }))
}

fn width(id: u64) -> usize {
    1 << ((id & KVM_REG_SIZE_MASK) >> KVM_REG_SIZE_SHIFT)
}

/// Every register KVM names for `vcpu`: asked first how many there are
/// (KVM_GET_REG_LIST answers E2BIG with the count), then for that many.
fn register_list(vcpu: &VcpuFd) -> anyhow::Result<Vec<u64>> {
    let mut room = 0;
    loop {
        let mut list = RegList::new(room)
            .map_err(|error| anyhow::anyhow!("cannot list a processor's registers: {error:?}"))?;
        match vcpu.get_reg_list(&mut list) {
            Ok(()) => return Ok(list.as_slice().to_vec()),
            Err(error) if error.errno() == libc::E2BIG => {
                let asked = usize::try_from(list.as_fam_struct_ref().n)?;
                anyhow::ensure!(
                    asked > room,
                    "KVM asks room for {asked} registers and refuses {room}"
                );
                room = asked;
            }
            Err(error) => {
                return Err(error).context("cannot list a processor's registers");
            }
        }
    }
}

/// A processor's pending exceptions as kept in a state: the 16 bytes KVM's
/// struct starts with (the SError, whether it carries a syndrome, an external
/// data abort, the syndrome); KVM's reserved words are always zero.
fn events_bytes(events: &kvm_vcpu_events) -> Vec<u8> {
    let pending = &events.exception;
    let mut bytes = vec![0; EVENTS];
    bytes[0] = pending.serror_pending;
    bytes[1] = pending.serror_has_esr;
    bytes[2] = pending.ext_dabt_pending;
    bytes[8..].copy_from_slice(&pending.serror_esr.to_le_bytes());
    bytes
}

/// The pending exceptions a state holds; none in a state of a build before.
fn events_of(bytes: &[u8]) -> anyhow::Result<Option<kvm_vcpu_events>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    anyhow::ensure!(
        bytes.len() == EVENTS,
        "the saved pending exceptions have {} bytes where this vmm keeps {EVENTS}",
        bytes.len()
    );
    let mut events = kvm_vcpu_events::default();
    events.exception.serror_pending = bytes[0];
    events.exception.serror_has_esr = bytes[1];
    events.exception.ext_dabt_pending = bytes[2];
    events.exception.serror_esr = u64::from_le_bytes(bytes[8..].try_into()?);
    Ok(Some(events))
}

pub fn save_processor(vcpu: &VcpuFd, _host: &Host) -> anyhow::Result<saved::Processor> {
    let registers = register_list(vcpu)?
        .into_iter()
        .map(|id| {
            let mut value = vec![0; width(id)];
            vcpu.get_one_reg(id, &mut value)
                .with_context(|| format!("cannot read register {id:#x}"))?;
            Ok(saved::Register { id, value })
        })
        .collect::<anyhow::Result<_>>()?;
    let state = vcpu.get_mp_state()?;
    let events = vcpu
        .get_vcpu_events()
        .context("cannot read a processor's pending exceptions")?;
    Ok(saved::Processor {
        mp_state: state.mp_state.to_le_bytes().to_vec(),
        registers,
        events: events_bytes(&events),
        ..Default::default()
    })
}

pub fn restore_processor(
    vcpu: &VcpuFd,
    saved: &saved::Processor,
    host: &Host,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !saved.registers.is_empty(),
        "the state holds no registers of an arm64 processor"
    );
    let missing = shown_of(saved).lacks(&host.shown);
    anyhow::ensure!(
        missing.is_empty(),
        "this host's processor lacks what the machine was shown: {}",
        missing.join(", ")
    );
    for register in &saved.registers {
        vcpu.set_one_reg(register.id, &register.value)
            .map_err(anyhow::Error::from)
            .context(crate::vm::NotTaken(format!("register {:#x}", register.id)))?;
    }
    if let Some(events) = events_of(&saved.events)? {
        vcpu.set_vcpu_events(&events)
            .context("this host does not take the processor's pending exceptions")?;
    }
    let bytes: [u8; 4] = saved
        .mp_state
        .as_slice()
        .try_into()
        .context("the state's power state of a processor is not 4 bytes")?;
    vcpu.set_mp_state(kvm_mp_state {
        mp_state: u32::from_le_bytes(bytes),
    })?;
    Ok(())
}

pub fn processor_as(
    _vcpu: &VcpuFd,
    _first: &saved::Processor,
    _id: u8,
    _count: u8,
) -> anyhow::Result<()> {
    Ok(())
}

/// KVM_REG_ARM_TIMER_CNT: the virtual counter, which the guest's clock and
/// timers count by. Its write sets the offset every processor of the
/// machine sees it through (the VM's voffset), so it is read and written on
/// the first processor alone.
const TIMER_CNT: u64 = 0x6030_0000_0013_df1a;

/// What a machine counts its time by, read when its processors are held
/// still: the virtual counter. Put back at the resume (`run_on`), it leaves
/// the time it was held out, as a restore does for a hibernation.
pub struct Still {
    counter: u64,
}

pub fn still(_vm: &VmFd, vcpus: &[&VcpuFd]) -> anyhow::Result<Still> {
    let first = vcpus.first().context("the machine has no processor")?;
    let mut value = [0u8; 8];
    first
        .get_one_reg(TIMER_CNT, &mut value)
        .context("cannot read the machine's virtual counter")?;
    Ok(Still {
        counter: u64::from_le_bytes(value),
    })
}

pub fn run_on(_vm: &VmFd, vcpus: &[&VcpuFd], still: &Still) -> anyhow::Result<()> {
    let first = vcpus.first().context("the machine has no processor")?;
    first
        .set_one_reg(TIMER_CNT, &still.counter.to_le_bytes())
        .context("cannot set the machine's virtual counter back")?;
    Ok(())
}

/// Nothing here is read before the processors.
pub struct Early;

pub fn chips_early(_vm: &VmFd, _irqchip: &Irqchip) -> anyhow::Result<Early> {
    Ok(Early)
}

pub fn save_chips(_vm: &VmFd, irqchip: &Irqchip, _early: Early) -> anyhow::Result<saved::Chips> {
    let gic = match irqchip {
        Irqchip::V3(chip) => {
            let cpus = *chip.cpus.get().context("the GIC was never set up")?;
            gic::saved::save(chip, cpus)?
        }
        Irqchip::V2(chip) => {
            let cpus = *chip.cpus.get().context("the GIC was never set up")?;
            gic_v2::saved::save(chip, cpus)?
        }
    };
    Ok(saved::Chips {
        gic,
        interrupt_controller: irqchip.controller().into(),
        ..Default::default()
    })
}

/// The words a machine's interrupt controller is said in.
fn named(controller: saved::InterruptController) -> &'static str {
    match controller {
        saved::InterruptController::GicV3 => "gic-v3",
        saved::InterruptController::GicV2 => "gic-v2",
    }
}

pub fn restore_chips(_vm: &VmFd, irqchip: &Irqchip, saved: &saved::Chips) -> anyhow::Result<()> {
    let was = saved.interrupt_controller();
    anyhow::ensure!(
        was == irqchip.controller(),
        "the state is of a machine with a {}, and this one is built with a {}: a machine keeps its interrupt controller for life",
        named(was),
        named(irqchip.controller())
    );
    match irqchip {
        Irqchip::V3(chip) => {
            anyhow::ensure!(
                !saved.gic.is_empty(),
                "the state holds no GICv3 of an arm64 machine"
            );
            gic::saved::restore(chip, &saved.gic)
        }
        Irqchip::V2(chip) => {
            anyhow::ensure!(
                !saved.gic.is_empty(),
                "the state holds no GICv2 of an arm64 machine"
            );
            gic_v2::saved::restore(chip, &saved.gic)
        }
    }
}

pub fn shown_here(kvm: &Kvm, _count: u8) -> anyhow::Result<Shown> {
    offered(kvm)
}

pub fn shown_saved<'a>(
    saved: impl IntoIterator<Item = &'a saved::Processor>,
) -> anyhow::Result<Shown> {
    saved
        .into_iter()
        .next()
        .map(shown_of)
        .context("the state holds no processor")
}

/// The helper processor that puts a machine's memory back in sight is made
/// on x86-64 alone (`vm::refill`): there is none here to set.
pub fn follow(_helper: &VcpuFd, _first: &VcpuFd) -> anyhow::Result<()> {
    Ok(())
}

/// As [`follow`]: nothing to set here.
pub fn follow_clock(_helper: &VcpuFd, _first: &VcpuFd) -> anyhow::Result<()> {
    Ok(())
}

/// As [`follow`]: nothing to set here.
pub fn clock_again(_vm: &VmFd, _still: &Still) -> anyhow::Result<()> {
    Ok(())
}

/// As [`follow`]: nothing to set here.
pub fn clock_set_again(_vm: &VmFd) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// On KVM: the virtual counter read when a machine is held still and set
    /// back after a while reads as it did then, and goes on from there.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_the_counter_set_back_after_a_hold_leaves_the_hold_out() {
        let kvm = Kvm::new().expect("KVM");
        let vm = kvm.create_vm().expect("a VM");
        let vcpu = vm.create_vcpu(0).expect("processor 0");
        cpu::init(&vm, &vcpu, true).expect("it starts");
        let counter = |vcpu: &VcpuFd| {
            let mut value = [0u8; 8];
            vcpu.get_one_reg(TIMER_CNT, &mut value)
                .expect("the counter reads");
            u64::from_le_bytes(value)
        };
        let still = still(&vm, &[&vcpu]).expect("read");
        std::thread::sleep(std::time::Duration::from_millis(300));
        let held = counter(&vcpu) - still.counter;
        assert!(held > 0, "the counter runs while it is held");
        run_on(&vm, &[&vcpu], &still).expect("set back");
        let after = counter(&vcpu);
        assert!(
            after >= still.counter && after - still.counter < held / 30,
            "the counter goes on from where it was held, not 300 ms later: {} then {after}, {held} ticks held",
            still.counter
        );
    }

    #[test]
    fn a_pending_serror_is_kept_whole_and_a_state_before_holds_none() {
        let mut events = kvm_vcpu_events::default();
        events.exception.serror_pending = 1;
        events.exception.serror_has_esr = 1;
        events.exception.serror_esr = 0x1_0000_00c4;
        let bytes = events_bytes(&events);
        assert_eq!(bytes.len(), EVENTS);
        assert_eq!(events_of(&bytes).unwrap(), Some(events));
        assert_eq!(events_of(&[]).unwrap(), None);
        assert!(events_of(&bytes[..15]).is_err());
    }

    #[test]
    #[ignore = "reads this host's processor: needs KVM on arm64"]
    fn this_host_shows_its_processor_and_lacks_nothing_of_it() {
        let here = Shown::here().unwrap();
        println!("this host shows: {here}");
        assert!(here.to_string().starts_with("MIDR_EL1 0x"));
        assert!(here.lacks(&here).is_empty());
        assert_eq!(here.to_string().parse::<Shown>().unwrap(), here);
    }
}
