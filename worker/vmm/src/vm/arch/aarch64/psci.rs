//! A processor's start and stop, decided by the vmm: KVM forwards the
//! machine's PSCI CPU_ON and CPU_OFF (Documentation/virt/kvm/devices/vm.rst,
//! KVM_ARM_VM_SMCCC_FILTER), and a processor the vmm has not given the
//! machine is refused with DENIED, the policy
//! Documentation/arch/arm64/cpu-hotplug.rst describes for a virtual machine.
//! A start is carried out on the started processor's own thread, which alone
//! may set its registers.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::Context;
use kvm_bindings::{
    KVM_ARM_VM_SMCCC_CTRL, KVM_ARM_VM_SMCCC_FILTER, KVM_MP_STATE_RUNNABLE, KVM_MP_STATE_STOPPED,
    kvm_device_attr, kvm_mp_state, kvm_smccc_filter,
    kvm_smccc_filter_action_KVM_SMCCC_FILTER_FWD_TO_USER, kvm_vcpu_init,
};
use kvm_ioctls::{VcpuFd, VmFd};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::{cpu, layout};
use crate::vm::processors::Presence;

const CPU_OFF: u32 = 0x8400_0002;
const CPU_ON_32: u32 = 0x8400_0003;
const CPU_ON: u32 = 0xc400_0003;
const SUCCESS: u64 = 0;
const INVALID: u64 = (-2_i64) as u64;
const DENIED: u64 = (-3_i64) as u64;
const ALREADY_ON: u64 = (-4_i64) as u64;

/// Has KVM forward CPU_OFF, CPU_ON (32-bit) and CPU_ON (64-bit) to the
/// vmm; set before any processor runs.
pub fn forward(vm: &VmFd) -> anyhow::Result<()> {
    for (base, count) in [(CPU_OFF, 2), (CPU_ON, 1)] {
        let filter = kvm_smccc_filter {
            base,
            nr_functions: count,
            action: kvm_smccc_filter_action_KVM_SMCCC_FILTER_FWD_TO_USER as u8,
            pad: [0; 15],
        };
        vm.set_device_attr(&kvm_device_attr {
            flags: 0,
            group: KVM_ARM_VM_SMCCC_CTRL,
            attr: u64::from(KVM_ARM_VM_SMCCC_FILTER),
            addr: std::ptr::from_ref(&filter) as u64,
        })
        .context(
            "this host's KVM cannot leave a processor's start to the vmm (KVM_ARM_VM_SMCCC_FILTER)",
        )?;
    }
    Ok(())
}

/// An argument of the call `called` as it means it: a 32-bit call's are its
/// registers' low halves, whatever the upper ones hold.
fn of_call(called: u32, value: u64) -> u64 {
    if called == CPU_ON_32 {
        value & 0xffff_ffff
    } else {
        value
    }
}

#[derive(Debug, Clone, Copy)]
struct Start {
    entry: u64,
    context: u64,
}

pub struct Psci {
    init: kvm_vcpu_init,
    presence: Arc<Presence>,
    starts: Vec<Mutex<Option<Start>>>,
    on: Arc<[AtomicBool]>,
    threads: Vec<AtomicU64>,
    seeded: OnceLock<()>,
}

/// The processors processor `id` names in an MPIDR: Aff1 its sixteens, Aff0
/// the rest, as KVM gives them (and the device tree says).
fn of_affinity(mpidr: u64) -> Option<usize> {
    let low = mpidr & 0xff;
    let high = (mpidr >> 8) & 0xff;
    (low < 16 && mpidr >> 16 == 0).then(|| usize::try_from(high * 16 + low).unwrap_or(usize::MAX))
}

impl Psci {
    pub fn new(vm: &VmFd, count: u8, presence: Arc<Presence>) -> anyhow::Result<Self> {
        let init = cpu::preferred(vm)?;
        let count = usize::from(count);
        let on: Arc<[AtomicBool]> = (0..count).map(|_| AtomicBool::new(false)).collect();
        // A processor the machine stopped by CPU_OFF is one it no longer
        // runs: a shrink takes it at once (worker/vmm/vmm.ts, orders.resize).
        presence.stopped_by(Box::new({
            let on = on.clone();
            move |id| on.get(id).is_some_and(|on| !on.load(Ordering::SeqCst))
        }));
        Ok(Self {
            init,
            presence,
            starts: (0..count).map(|_| Mutex::new(None)).collect(),
            on,
            threads: (0..count).map(|_| AtomicU64::new(0)).collect(),
            seeded: OnceLock::new(),
        })
    }

    /// Learns which processors run, from their power state, before any of
    /// them runs: a booted machine's first, a restored machine's as saved.
    pub fn seed(&self, vcpus: &[VcpuFd]) {
        self.seeded.get_or_init(|| {
            for (on, vcpu) in self.on.iter().zip(vcpus) {
                let running = vcpu
                    .get_mp_state()
                    .is_ok_and(|state| state.mp_state != KVM_MP_STATE_STOPPED);
                on.store(running, Ordering::SeqCst);
            }
        });
    }

    pub fn here(&self, id: usize, thread: libc::pthread_t) {
        if let Some(slot) = self.threads.get(id) {
            slot.store(thread, Ordering::SeqCst);
        }
    }

    /// Starts processor `id` if the machine asked for it, on its own thread.
    pub fn before_run(&self, id: usize, vcpu: &VcpuFd) {
        let Some(start) = self
            .starts
            .get(id)
            .and_then(|start| crate::vm::bus::lock(start).take())
        else {
            return;
        };
        let started = (|| -> anyhow::Result<()> {
            let mut init = self.init;
            init.features[0] |= 1 << kvm_bindings::KVM_ARM_VCPU_PSCI_0_2;
            vcpu.vcpu_init(&init)?;
            cpu::registers(vcpu, start.entry, start.context)?;
            vcpu.set_mp_state(kvm_mp_state {
                mp_state: KVM_MP_STATE_RUNNABLE,
            })?;
            Ok(())
        })();
        if let Err(error) = started {
            tracing::warn!(processor = id, %error, "cannot start a processor the machine asked for; it may ask again");
            if let Some(on) = self.on.get(id) {
                on.store(false, Ordering::SeqCst);
            }
        }
    }

    /// Answers the machine's PSCI call `function` from processor `id`.
    pub fn call(&self, id: usize, vcpu: &VcpuFd, function: u64, kick: impl Fn(libc::pthread_t)) {
        let argument = |n| {
            let mut value = [0; 8];
            vcpu.get_one_reg(cpu::core(n), &mut value)
                .map_or(0, |_| u64::from_le_bytes(value))
        };
        let answer = match u32::try_from(function) {
            Ok(called @ (CPU_ON | CPU_ON_32)) => {
                let (mpidr, entry, context) = (
                    of_call(called, argument(1)),
                    of_call(called, argument(2)),
                    of_call(called, argument(3)),
                );
                self.start(mpidr, entry, context, &kick)
            }
            Ok(CPU_OFF) => {
                if let Some(on) = self.on.get(id) {
                    on.store(false, Ordering::SeqCst);
                }
                let _ = vcpu.set_mp_state(kvm_mp_state {
                    mp_state: KVM_MP_STATE_STOPPED,
                });
                if self.presence.removing(id) {
                    self.presence.given_up(id);
                }
                return;
            }
            _ => INVALID,
        };
        let _ = cpu::set(vcpu, cpu::core(0), answer);
    }

    fn start(&self, mpidr: u64, entry: u64, context: u64, kick: &impl Fn(libc::pthread_t)) -> u64 {
        let Some(target) = of_affinity(mpidr).filter(|target| *target < self.on.len()) else {
            return INVALID;
        };
        if !self.presence.given(target) {
            return DENIED;
        }
        if self.on[target].swap(true, Ordering::SeqCst) {
            return ALREADY_ON;
        }
        *crate::vm::bus::lock(&self.starts[target]) = Some(Start { entry, context });
        #[cfg(feature = "testing")]
        if testing::holding() {
            return SUCCESS;
        }
        let thread = self.threads[target].load(Ordering::SeqCst);
        if thread != 0 {
            kick(thread);
        }
        SUCCESS
    }
}

/// Writes the processors the machine is to run into the comeback page, as
/// the guest module reads them (offset 120, 256 bits), and tells it.
pub fn write(memory: &GuestMemoryMmap, given: &[bool]) -> anyhow::Result<()> {
    let mut words = [0_u64; 4];
    for (id, _) in given
        .iter()
        .enumerate()
        .filter(|(_, given)| **given)
        .take(256)
    {
        words[id / 64] |= 1 << (id % 64);
    }
    let bytes: Vec<u8> = words.iter().flat_map(|word| word.to_le_bytes()).collect();
    memory
        .write_slice(
            &bytes,
            GuestAddress(layout::COMEBACK + crate::vm::comeback::PROCESSORS_AT),
        )
        .context("cannot tell the machine which processors it has")
}

pub fn tell(memory: &GuestMemoryMmap, vm: &VmFd, given: &[bool]) {
    if let Err(error) = write(memory, given) {
        tracing::warn!(%error, "cannot tell the machine which processors it has");
        return;
    }
    if let Err(error) = super::tell_module(vm) {
        tracing::warn!(%error, "cannot tell the machine which processors it has");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_32_bit_start_reads_its_arguments_low_halves_and_a_64_bit_one_whole() {
        let value = 0xdead_beef_8008_0000;
        assert_eq!(of_call(CPU_ON_32, value), 0x8008_0000);
        assert_eq!(of_call(CPU_ON, value), value);
    }

    #[test]
    fn an_mpidr_names_the_processor_the_device_tree_gave_it() {
        assert_eq!(of_affinity(0), Some(0));
        assert_eq!(of_affinity(0x0f), Some(15));
        assert_eq!(of_affinity(0x100), Some(16));
        assert_eq!(of_affinity(0x10), None);
        assert_eq!(of_affinity(0x1_0000), None);
    }
}

/// For the vmm's own tests: a start the machine is answered SUCCESS for is
/// queued and its processor not woken, so that it is taken up only by what
/// wakes the processor next (a pause).
#[cfg(feature = "testing")]
pub mod testing {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    static HOLDING: AtomicBool = AtomicBool::new(false);
    static HELD: AtomicUsize = AtomicUsize::new(0);

    /// Holds every start from now on, or lets them be woken again.
    pub fn hold_starts(hold: bool) {
        HOLDING.store(hold, Ordering::SeqCst);
    }

    /// How many starts were held.
    pub fn held_starts() -> usize {
        HELD.load(Ordering::SeqCst)
    }

    pub(super) fn holding() -> bool {
        let holding = HOLDING.load(Ordering::SeqCst);
        if holding {
            HELD.fetch_add(1, Ordering::SeqCst);
        }
        holding
    }
}
