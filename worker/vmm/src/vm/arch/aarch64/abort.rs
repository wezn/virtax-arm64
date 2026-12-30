//! A data abort KVM has no syndrome for (KVM_EXIT_ARM_NISV, asked for with
//! KVM_CAP_ARM_NISV_TO_USER): what the vmm does with it.
//!
//! A machine's kernel cleans the data cache of a page it maps to run (DC CVAU)
//! unless the processor says it need not (CTR_EL0's IDC). Run on a page of the
//! read-only assets that is not yet mapped at stage 2, the instruction can fault.
//! KVM takes a cache maintenance abort as
//! a write, a write to a read-only slot as an access to emulate, and has no
//! syndrome to emulate it with: without the vmm's asking, KVM_RUN fails with
//! ENOSYS and the machine ends. The assets are never written, so there is
//! nothing to clean, and KVM does the maintenance an executable page needs as
//! it maps it: the instruction is stepped over, as KVM itself steps over one
//! outside any slot. Any other abort without a syndrome ends the machine, in
//! words that say what it was.

use std::ops::Range;

/// ESR_ELx.CM: the abort is a cache maintenance instruction's.
const CACHE_MAINTENANCE: u64 = 1 << 8;
/// ESR_ELx.WnR: KVM gives it set for cache maintenance too.
const WRITE: u64 = 1 << 6;

#[derive(Debug, PartialEq, Eq)]
pub enum Abort {
    /// Cache maintenance on the read-only assets: stepped over.
    Skipped,
    /// Anything else: the machine ends, with these words.
    Ends(String),
}

/// What an abort at `ipa` with KVM's sanitised syndrome `iss` (CM, WnR and
/// the fault status alone) is, given the read-only ranges the machine shows.
pub fn judge(iss: u64, ipa: u64, readonly: &[Range<u64>]) -> Abort {
    let shown = readonly.iter().any(|range| range.contains(&ipa));
    match (iss & CACHE_MAINTENANCE != 0, shown) {
        (true, true) => Abort::Skipped,
        (true, false) => Abort::Ends(format!(
            "a processor ran cache maintenance at {ipa:#x}, outside the machine's read-only assets, and KVM cannot emulate it (syndrome {iss:#x})"
        )),
        (false, _) => Abort::Ends(format!(
            "a processor {} {ipa:#x} with an instruction KVM gives no syndrome for, and it cannot be emulated (syndrome {iss:#x})",
            if iss & WRITE != 0 {
                "wrote to"
            } else {
                "read from"
            },
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ASSETS: Range<u64> = 0x10_0000_0000..0x11_0000_0000;

    #[test]
    fn cache_maintenance_on_the_readonly_assets_is_stepped_over() {
        // DC CVAU's syndrome as KVM gives it: CM and WnR set, a translation fault at level 3.
        assert_eq!(judge(0x147, 0x0010_c07b_3000, &[ASSETS]), Abort::Skipped);
        assert_eq!(judge(0x147, ASSETS.start, &[ASSETS]), Abort::Skipped);
    }

    #[test]
    fn cache_maintenance_anywhere_else_ends_the_machine_in_words() {
        let Abort::Ends(said) = judge(0x147, ASSETS.end, &[ASSETS]) else {
            panic!("the end of the assets is not theirs");
        };
        assert!(
            said.contains(
                "cache maintenance at 0x1100000000, outside the machine's read-only assets"
            ),
            "{said}"
        );
        assert!(matches!(
            judge(0x147, 0x0010_c07b_3000, &[]),
            Abort::Ends(_)
        ));
    }

    #[test]
    fn a_load_or_store_without_a_syndrome_ends_the_machine_even_on_the_assets() {
        let Abort::Ends(said) = judge(0x47, 0x0010_c07b_3000, &[ASSETS]) else {
            panic!("a store is never stepped over");
        };
        assert!(said.contains("wrote to 0x10c07b3000"), "{said}");
        let Abort::Ends(said) = judge(0x07, 0x0010_c07b_3000, &[ASSETS]) else {
            panic!("a load is never stepped over");
        };
        assert!(said.contains("read from 0x10c07b3000"), "{said}");
    }
}

/// The abort itself, on this host's KVM: a processor with a page of code
/// runs one instruction on an untouched page of a read-only slot, then
/// stores to an address outside any slot, which the vmm sees as a write. It
/// runs as a kernel does, its MMU on over an identity map of Normal memory;
/// an exception it takes is a store to another address outside any slot.
#[cfg(all(test, target_arch = "aarch64"))]
mod on_kvm {
    use kvm_bindings::{
        KVM_EXIT_ARM_NISV, KVM_MEM_READONLY, KVM_REG_ARM64, KVM_REG_ARM64_SYSREG, KVM_REG_SIZE_U64,
        kvm_userspace_memory_region,
    };
    use kvm_ioctls::{Kvm, VcpuExit, VcpuFd, VmFd};

    use super::super::cpu;
    use super::super::machine::{aborts_to_vmm, without_syndrome};

    const CODE: u64 = 0x8000_0000;
    const ASSETS: u64 = 0x9000_0000;
    const ASSETS_SIZE: usize = 2 << 20;
    const DONE: u64 = 0xa000_0000;
    const FAULTED: u64 = 0xa000_1000;
    /// In the code's page, a table of level 1 for an identity map of 0x8000_0000..0xc000_0000.
    const TABLE: usize = 0x1000;
    /// In the code's page, the vectors: each a store of x0 to FAULTED.
    const VECTORS: usize = 0x800;
    /// A block of Normal write-back memory, inner shareable, accessed.
    const BLOCK: u64 = 0x8000_0000 | 1 << 10 | 3 << 8 | 0b01;
    /// T0SZ 32 (a walk from level 1), write-back walks, inner shareable; no walks from TTBR1.
    const TCR: u64 = 32 | 1 << 8 | 1 << 10 | 3 << 12 | 1 << 23;
    /// Attribute 0: Normal write-back.
    const MAIR: u64 = 0xff;
    /// SCTLR_EL1's M, C and I.
    const PAGING: u64 = 1 | 1 << 2 | 1 << 12;
    const DC_CVAU_X1: u32 = 0xd50b_7b21;
    const DC_CVAC_X1: u32 = 0xd50b_7a21;
    const IC_IVAU_X1: u32 = 0xd50b_7521;
    const DC_ZVA_X1: u32 = 0xd50b_7421;
    const LDP_X3_X4_X2: u32 = 0xa940_1043;
    const STR_X0_X2: u32 = 0xf900_0040;
    const STR_X0_X5: u32 = 0xf900_00a0;
    const BRANCH_TO_SELF: u32 = 0x1400_0000;

    const fn system(op0: u64, op1: u64, crn: u64, crm: u64, op2: u64) -> u64 {
        KVM_REG_ARM64
            | KVM_REG_SIZE_U64
            | KVM_REG_ARM64_SYSREG as u64
            | op0 << 14
            | op1 << 11
            | crn << 7
            | crm << 3
            | op2
    }

    const SCTLR_EL1: u64 = system(3, 0, 1, 0, 0);
    const TTBR0_EL1: u64 = system(3, 0, 2, 0, 0);
    const TCR_EL1: u64 = system(3, 0, 2, 0, 2);
    const ESR_EL1: u64 = system(3, 0, 5, 2, 0);
    const MAIR_EL1: u64 = system(3, 0, 10, 2, 0);
    const VBAR_EL1: u64 = system(3, 0, 12, 0, 0);

    fn get(vcpu: &VcpuFd, id: u64) -> u64 {
        let mut value = [0_u8; 8];
        vcpu.get_one_reg(id, &mut value).expect("a register");
        u64::from_le_bytes(value)
    }

    struct Machine {
        _vm: VmFd,
        vcpu: VcpuFd,
        _memory: [Mapped; 2],
    }

    struct Mapped(*mut libc::c_void, usize);

    impl Drop for Mapped {
        fn drop(&mut self) {
            // SAFETY: the mapping was made by mapped() with this size, and KVM is done with it.
            unsafe { libc::munmap(self.0, self.1) };
        }
    }

    fn mapped(size: usize, protection: libc::c_int) -> Mapped {
        // SAFETY: an anonymous mapping of its own.
        let at = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(at, libc::MAP_FAILED);
        // SAFETY: the mapping just made.
        assert_eq!(unsafe { libc::mprotect(at, size, protection) }, 0);
        Mapped(at, size)
    }

    fn machine(instruction: u32, ask: bool) -> Machine {
        let vm = Kvm::new().expect("KVM").create_vm().expect("a VM");
        if ask {
            assert!(
                aborts_to_vmm(&vm),
                "this host's KVM gives no aborts without a syndrome"
            );
        }
        let code = mapped(0x1_0000, libc::PROT_READ | libc::PROT_WRITE);
        let program = [instruction, STR_X0_X2, BRANCH_TO_SELF];
        for (at, word) in program.iter().enumerate() {
            // SAFETY: within the code's mapping, which is writable.
            unsafe { code.0.cast::<u32>().add(at).write(*word) };
        }
        for vector in 0..16 {
            // SAFETY: within the code's mapping, which is writable.
            unsafe {
                code.0
                    .cast::<u32>()
                    .add((VECTORS + vector * 0x80) / 4)
                    .write(STR_X0_X5)
            };
        }
        // SAFETY: within the code's mapping, which is writable; entry 2 maps 0x8000_0000.
        unsafe { code.0.cast::<u64>().add(TABLE / 8 + 2).write(BLOCK) };
        let assets = mapped(ASSETS_SIZE, libc::PROT_READ);
        for (slot, at, mapping, flags) in
            [(0, CODE, &code, 0), (1, ASSETS, &assets, KVM_MEM_READONLY)]
        {
            let region = kvm_userspace_memory_region {
                slot,
                flags,
                guest_phys_addr: at,
                memory_size: mapping.1 as u64,
                userspace_addr: mapping.0 as u64,
            };
            // SAFETY: the mappings live in the Machine, beside the VM.
            unsafe { vm.set_user_memory_region(region) }.expect("a slot");
        }
        let vcpu = vm.create_vcpu(0).expect("a processor");
        vcpu.vcpu_init(&cpu::preferred(&vm).expect("a target"))
            .expect("the processor set up");
        cpu::registers(&vcpu, CODE, 0).expect("its registers");
        cpu::set(&vcpu, cpu::core(1), ASSETS + 0x3000).expect("x1");
        cpu::set(&vcpu, cpu::core(2), DONE).expect("x2");
        cpu::set(&vcpu, cpu::core(5), FAULTED).expect("x5");
        cpu::set(&vcpu, VBAR_EL1, CODE + VECTORS as u64).expect("VBAR_EL1");
        cpu::set(&vcpu, MAIR_EL1, MAIR).expect("MAIR_EL1");
        cpu::set(&vcpu, TCR_EL1, TCR).expect("TCR_EL1");
        cpu::set(&vcpu, TTBR0_EL1, CODE + TABLE as u64).expect("TTBR0_EL1");
        let sctlr = get(&vcpu, SCTLR_EL1) & !0b10 | PAGING;
        cpu::set(&vcpu, SCTLR_EL1, sctlr).expect("SCTLR_EL1");
        Machine {
            _vm: vm,
            vcpu,
            _memory: [code, assets],
        }
    }

    /// Runs the machine until it stores to DONE: how many instructions the vmm
    /// stepped over, or what ended it (KVM_RUN's errno, or the vmm's words).
    fn run(machine: &mut Machine) -> Result<usize, String> {
        let assets = ASSETS..ASSETS + ASSETS_SIZE as u64;
        let readonly = std::slice::from_ref(&assets);
        let mut stepped = 0;
        for _ in 0..16 {
            match machine.vcpu.run() {
                Ok(VcpuExit::MmioWrite(DONE, _)) => return Ok(stepped),
                Ok(VcpuExit::MmioWrite(FAULTED, _)) => {
                    let esr = get(&machine.vcpu, ESR_EL1);
                    return Err(format!(
                        "the processor took an exception (ESR_EL1 {esr:#x})"
                    ));
                }
                Ok(VcpuExit::Unsupported(KVM_EXIT_ARM_NISV)) => {
                    without_syndrome(&mut machine.vcpu, readonly)?;
                    stepped += 1;
                }
                Ok(other) => return Err(format!("an exit the test does not take: {other:?}")),
                Err(error) => return Err(format!("KVM_RUN: errno {}", error.errno())),
            }
        }
        Err("the machine never stored to DONE".into())
    }

    #[test]
    #[ignore = "needs /dev/kvm on an arm64 host"]
    fn unasked_kvm_fails_a_cache_maintenance_on_the_readonly_assets_with_enosys() {
        // Use a clean to the point of coherency. On GB10 (CTR_EL0.IDC=1)
        // a clean to the point of unification can complete without a fault.
        assert_eq!(
            run(&mut machine(DC_CVAC_X1, false)),
            Err(format!("KVM_RUN: errno {}", libc::ENOSYS))
        );
    }

    #[test]
    #[ignore = "needs /dev/kvm on an arm64 host"]
    fn cache_maintenance_on_the_readonly_assets_is_stepped_over_and_the_machine_goes_on() {
        assert_eq!(run(&mut machine(DC_CVAC_X1, true)), Ok(1));
        // Processors differ on whether these instructions fault. Require
        // exactly one step for each that unasked KVM failed to emulate.
        for instruction in [DC_CVAU_X1, IC_IVAU_X1] {
            let expected = match run(&mut machine(instruction, false)) {
                Ok(0) => 0,
                Err(error) if error == format!("KVM_RUN: errno {}", libc::ENOSYS) => 1,
                other => panic!("unexpected result for {instruction:#x}: {other:?}"),
            };
            assert_eq!(run(&mut machine(instruction, true)), Ok(expected));
        }
    }

    #[test]
    #[ignore = "needs /dev/kvm on an arm64 host"]
    fn a_load_pair_without_a_syndrome_ends_the_machine_in_words() {
        let said = run(&mut machine(LDP_X3_X4_X2, true)).expect_err("never stepped over");
        assert!(said.contains("read from 0xa0000000"), "{said}");
    }

    #[test]
    #[ignore = "needs /dev/kvm on an arm64 host"]
    fn zeroing_the_readonly_assets_ends_the_machine_and_is_never_stepped_over() {
        let said = run(&mut machine(DC_ZVA_X1, true)).expect_err("never stepped over");
        assert!(said.contains("wrote to 0x90003000"), "{said}");
    }
}
