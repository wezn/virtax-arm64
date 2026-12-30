use kvm_bindings::{
    CpuId, KVM_MAX_CPUID_ENTRIES, Msrs, kvm_cpuid_entry2, kvm_fpu, kvm_msr_entry, kvm_regs,
    kvm_segment,
};
use kvm_ioctls::{Kvm, VcpuFd};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::layout;

const HYPERVISOR: u32 = 1 << 31;
const TSC_DEADLINE: u32 = 1 << 24;
const HTT: u32 = 1 << 28;
const OSXSAVE: u32 = 1 << 27;
const APIC: u32 = 1 << 9;
const OSPKE: u32 = 1 << 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Register {
    Eax,
    Ebx,
    Ecx,
    Edx,
}

impl Register {
    pub fn of(self, entry: &kvm_cpuid_entry2) -> u32 {
        match self {
            Self::Eax => entry.eax,
            Self::Ebx => entry.ebx,
            Self::Ecx => entry.ecx,
            Self::Edx => entry.edx,
        }
    }
}

pub struct Feature {
    pub function: u32,
    pub index: u32,
    pub registers: &'static [(Register, u32)],
}

pub const FEATURES: &[Feature] = &[
    Feature {
        function: 1,
        index: 0,
        registers: &[
            (Register::Ecx, !(HYPERVISOR | TSC_DEADLINE | OSXSAVE)),
            (Register::Edx, !(HTT | APIC)),
        ],
    },
    Feature {
        function: 7,
        index: 0,
        registers: &[
            (Register::Ebx, u32::MAX),
            (Register::Ecx, !OSPKE),
            (Register::Edx, u32::MAX),
        ],
    },
    Feature {
        function: 7,
        index: 1,
        registers: &[(Register::Eax, u32::MAX)],
    },
    Feature {
        function: 0xd,
        index: 0,
        registers: &[(Register::Eax, u32::MAX), (Register::Edx, u32::MAX)],
    },
    Feature {
        function: 0xd,
        index: 1,
        registers: &[(Register::Eax, u32::MAX)],
    },
    Feature {
        function: 0x8000_0001,
        index: 0,
        registers: &[(Register::Ecx, u32::MAX), (Register::Edx, u32::MAX)],
    },
    Feature {
        function: 0x8000_0008,
        index: 0,
        registers: &[(Register::Ebx, u32::MAX)],
    },
];

/// How many bits of an APIC id `count` processors take.
pub(super) fn width(count: u32) -> u32 {
    32 - count.saturating_sub(1).leading_zeros()
}

/// What processor `id` of `count` of a machine started here is shown: the
/// host's features, with every level of its topology (one package of `count`
/// cores, a thread each).
pub fn cpuid(kvm: &Kvm, id: u32, count: u32) -> anyhow::Result<CpuId> {
    let supported = kvm.get_supported_cpuid(KVM_MAX_CPUID_ENTRIES)?;
    CpuId::from_entries(&shown(supported.as_slice(), id, count))
        .map_err(|error| anyhow::anyhow!("{error:?}"))
}

/// What processor `id` of `count` is shown of a host whose KVM supports
/// `supported`, as [`cpuid`] gives it.
pub(super) fn shown(supported: &[kvm_cpuid_entry2], id: u32, count: u32) -> Vec<kvm_cpuid_entry2> {
    let mut entries = with_every_level(supported);
    place(&mut entries, id, count);
    entries
}

/// `supported` with the levels of leaves 0xb and 0x1f that a machine's
/// topology is said in: its threads (index 0), its cores (1) and the end of
/// the list (2). KVM lists the first level alone; without the second a
/// machine has no cores, and its kernel takes each processor for a package
/// or a thread of its own. A machine restored or given a processor after a
/// restore keeps the levels it was started with: its saved entries are
/// placed, not these.
fn with_every_level(supported: &[kvm_cpuid_entry2]) -> Vec<kvm_cpuid_entry2> {
    let mut entries = supported.to_vec();
    for function in [0xb, 0x1f] {
        let Some(first) = entries
            .iter()
            .find(|entry| entry.function == function && entry.index == 0)
            .copied()
        else {
            continue;
        };
        for index in 1..=2 {
            if !entries
                .iter()
                .any(|entry| entry.function == function && entry.index == index)
            {
                entries.push(kvm_cpuid_entry2 { index, ..first });
            }
        }
    }
    entries
}

/// Makes `entries` those of processor `id` of `count`: only where it sits
/// among them changes, never what they show it.
pub fn place(entries: &mut [kvm_cpuid_entry2], id: u32, count: u32) {
    let shift = width(count);
    for entry in entries {
        match entry.function {
            1 => {
                entry.ebx = (id << 24) | (count.min(255) << 16) | (8 << 8);
                entry.ecx |= HYPERVISOR | TSC_DEADLINE;
                if count > 1 {
                    entry.edx |= HTT;
                }
            }
            4 => {
                let level = (entry.eax >> 5) & 0x7;
                let sharing = if level >= 3 { count - 1 } else { 0 };
                // Bits 31:26 say the cores of the package less one, in six
                // bits: past 64 processors they say 63, the most they can.
                entry.eax = (entry.eax & 0x3fff)
                    | ((sharing & 0xfff) << 14)
                    | ((count - 1).min(0x3f) << 26);
            }
            0xb | 0x1f => {
                entry.edx = id;
                match entry.index {
                    0 => {
                        entry.eax = 0;
                        entry.ebx = 1;
                        entry.ecx = 1 << 8;
                    }
                    1 => {
                        entry.eax = shift;
                        entry.ebx = count;
                        entry.ecx = (2 << 8) | 1;
                    }
                    index => {
                        entry.eax = 0;
                        entry.ebx = 0;
                        entry.ecx = index;
                    }
                }
            }
            0x8000_0001 => entry.ecx &= !(1 << 1),
            0x8000_0008 => {
                entry.ecx = (entry.ecx & !0xf0ff) | ((count - 1) & 0xff) | (shift << 12);
            }
            0x8000_001e => {
                entry.eax = id;
                entry.ebx = id & 0xff;
                entry.ecx = 0;
            }
            _ => {}
        }
    }
}

pub fn msrs(vcpu: &VcpuFd) -> anyhow::Result<()> {
    let entries: Vec<_> = [
        (0x174, 0),
        (0x175, 0),
        (0x176, 0),
        (0xc000_0081, 0),
        (0xc000_0082, 0),
        (0xc000_0083, 0),
        (0xc000_0084, 0),
        (0xc000_0102, 0),
        (0x10, 0),
        (0x1a0, 1),
        (0x2ff, (1 << 11) | 6),
    ]
    .into_iter()
    .map(|(index, data)| kvm_msr_entry {
        index,
        data,
        ..Default::default()
    })
    .collect();
    let msrs = Msrs::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let set = vcpu.set_msrs(&msrs)?;
    anyhow::ensure!(
        set == entries.len(),
        "KVM took {set} of {} MSRs",
        entries.len()
    );
    Ok(())
}

fn gdt_entry(flags: u64, base: u64, limit: u64) -> u64 {
    ((base & 0xff00_0000) << 32)
        | ((flags & 0xf0ff) << 40)
        | ((limit & 0xf_0000) << 32)
        | ((base & 0x00ff_ffff) << 16)
        | (limit & 0xffff)
}

fn segment(entry: u64, index: u16) -> kvm_segment {
    let base = ((entry >> 16) & 0x00ff_ffff) | ((entry >> 32) & 0xff00_0000);
    let limit = (entry & 0xffff) | ((entry >> 32) & 0xf_0000);
    let granular = (entry >> 55) & 1 == 1;
    let present = ((entry >> 47) & 1) as u8;
    kvm_segment {
        base,
        limit: if granular {
            ((limit << 12) | 0xfff) as u32
        } else {
            limit as u32
        },
        selector: index * 8,
        type_: ((entry >> 40) & 0xf) as u8,
        present,
        dpl: ((entry >> 45) & 0x3) as u8,
        db: ((entry >> 54) & 1) as u8,
        s: ((entry >> 44) & 1) as u8,
        l: ((entry >> 53) & 1) as u8,
        g: u8::from(granular),
        avl: ((entry >> 52) & 1) as u8,
        unusable: u8::from(present == 0),
        padding: 0,
    }
}

pub fn long_mode(memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    let gdt = [
        0,
        gdt_entry(0xa09b, 0, 0xfffff),
        gdt_entry(0xc093, 0, 0xfffff),
        gdt_entry(0x808b, 0, 0xfffff),
    ];
    for (index, entry) in gdt.iter().enumerate() {
        memory.write_obj(*entry, GuestAddress(layout::GDT + index as u64 * 8))?;
    }
    memory.write_obj(0u64, GuestAddress(layout::IDT))?;
    memory.write_obj(layout::PDPT | 0x03, GuestAddress(layout::PML4))?;
    memory.write_obj(layout::PD | 0x03, GuestAddress(layout::PDPT))?;
    for index in 0..512u64 {
        memory.write_obj((index << 21) | 0x83, GuestAddress(layout::PD + index * 8))?;
    }
    Ok(())
}

pub fn registers(vcpu: &VcpuFd, entry: u64) -> anyhow::Result<()> {
    let gdt = [
        0,
        gdt_entry(0xa09b, 0, 0xfffff),
        gdt_entry(0xc093, 0, 0xfffff),
        gdt_entry(0x808b, 0, 0xfffff),
    ];
    let mut sregs = vcpu.get_sregs()?;
    sregs.gdt.base = layout::GDT;
    sregs.gdt.limit = (gdt.len() * 8 - 1) as u16;
    sregs.idt.base = layout::IDT;
    sregs.idt.limit = 7;
    let code = segment(gdt[1], 1);
    let data = segment(gdt[2], 2);
    sregs.cs = code;
    sregs.ds = data;
    sregs.es = data;
    sregs.fs = data;
    sregs.gs = data;
    sregs.ss = data;
    sregs.tr = segment(gdt[3], 3);
    sregs.cr3 = layout::PML4;
    sregs.cr4 |= 0x20;
    sregs.cr0 |= 0x8000_0001;
    sregs.efer |= 0x100 | 0x400;
    vcpu.set_sregs(&sregs)?;
    vcpu.set_regs(&kvm_regs {
        rflags: 0x2,
        rip: entry,
        rsp: layout::STACK,
        rbp: layout::STACK,
        rsi: layout::ZERO_PAGE,
        ..Default::default()
    })?;
    vcpu.set_fpu(&kvm_fpu {
        fcw: 0x37f,
        mxcsr: 0x1f80,
        ..Default::default()
    })?;
    Ok(())
}

const PROTECTED_GDT: [u64; 4] = [
    0,
    0x00cf_9b00_0000_ffff,
    0x00cf_9300_0000_ffff,
    0x008f_8b00_0000_ffff,
];
const PROTECTION_ENABLE: u64 = 1;
const EXTENSION_TYPE: u64 = 1 << 4;

pub fn protected_mode(memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    for (index, entry) in PROTECTED_GDT.iter().enumerate() {
        memory.write_obj(*entry, GuestAddress(layout::GDT + index as u64 * 8))?;
    }
    memory.write_obj(0u64, GuestAddress(layout::IDT))?;
    Ok(())
}

pub fn pvh_registers(vcpu: &VcpuFd, entry: u64) -> anyhow::Result<()> {
    let mut sregs = vcpu.get_sregs()?;
    sregs.gdt.base = layout::GDT;
    sregs.gdt.limit = (PROTECTED_GDT.len() * 8 - 1) as u16;
    sregs.idt.base = layout::IDT;
    sregs.idt.limit = 7;
    let data = segment(PROTECTED_GDT[2], 2);
    sregs.cs = segment(PROTECTED_GDT[1], 1);
    sregs.ds = data;
    sregs.es = data;
    sregs.fs = data;
    sregs.gs = data;
    sregs.ss = data;
    sregs.tr = segment(PROTECTED_GDT[3], 3);
    sregs.cr0 = PROTECTION_ENABLE | EXTENSION_TYPE;
    sregs.cr3 = 0;
    sregs.cr4 = 0;
    sregs.efer = 0;
    vcpu.set_sregs(&sregs)?;
    vcpu.set_regs(&kvm_regs {
        rflags: 0x2,
        rip: entry,
        rbx: layout::PVH_START,
        ..Default::default()
    })?;
    vcpu.set_fpu(&kvm_fpu {
        fcw: 0x37f,
        mxcsr: 0x1f80,
        ..Default::default()
    })?;
    Ok(())
}

pub fn local_interrupts(vcpu: &VcpuFd) -> anyhow::Result<()> {
    let mut lapic = vcpu.get_lapic()?;
    for (offset, mode) in [(0x350usize, 0x7u32), (0x360, 0x4)] {
        let mut bytes = [0u8; 4];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = lapic.regs[offset + index] as u8;
        }
        let value = (u32::from_le_bytes(bytes) & !0x700) | (mode << 8);
        for (index, byte) in value.to_le_bytes().into_iter().enumerate() {
            lapic.regs[offset + index] = byte as _;
        }
    }
    vcpu.set_lapic(&lapic)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_topology_field_is_wide_enough_for_every_processor() {
        assert_eq!(width(1), 0);
        assert_eq!(width(2), 1);
        assert_eq!(width(3), 2);
        assert_eq!(width(4), 2);
        assert_eq!(width(5), 3);
    }

    #[test]
    fn leaf_four_says_the_cores_of_the_package_up_to_the_most_its_six_bits_hold() {
        let cores = |count: u32| {
            let mut entries = vec![kvm_cpuid_entry2 {
                eax: 3 << 5,
                ..leaf(4, 0, 1)
            }];
            place(&mut entries, 0, count);
            (entries[0].eax >> 26, (entries[0].eax >> 14) & 0xfff)
        };
        assert_eq!(cores(1), (0, 0));
        assert_eq!(cores(8), (7, 7));
        assert_eq!(cores(64), (63, 63));
        for count in [65, 66, 128, 255] {
            assert_eq!(cores(count), (63, count - 1), "{count} processors");
        }
    }

    fn leaf(function: u32, index: u32, flags: u32) -> kvm_cpuid_entry2 {
        kvm_cpuid_entry2 {
            function,
            index,
            flags,
            ..Default::default()
        }
    }

    /// What KVM lists of the leaves a topology is said in, on an Intel host
    /// and on an AMD one: leaf 0xb with its first level alone, as both hosts
    /// the rigs run on list it.
    fn supported(amd: bool) -> Vec<kvm_cpuid_entry2> {
        let mut entries = vec![leaf(1, 0, 0), leaf(0xb, 0, 1), leaf(0x8000_0008, 0, 0)];
        if amd {
            entries.push(leaf(0x8000_001e, 0, 0));
        } else {
            entries.push(kvm_cpuid_entry2 {
                eax: 3 << 5,
                ..leaf(4, 0, 1)
            });
        }
        entries
    }

    /// Where a processor sits, as Linux reads leaf 0xb: the levels in order
    /// until one of type 0, the threads' shift and the cores' (the package's
    /// is the last level's), and its APIC id.
    fn sits(entries: &[kvm_cpuid_entry2]) -> (u32, u32, u32) {
        let (mut threads, mut cores) = (0, None);
        let mut apic = 0;
        for index in 0.. {
            let Some(level) = entries
                .iter()
                .find(|entry| entry.function == 0xb && entry.index == index)
            else {
                break;
            };
            apic = level.edx;
            match (level.ecx >> 8) & 0xff {
                1 => threads = level.eax & 0x1f,
                2 => cores = Some(level.eax & 0x1f),
                _ => break,
            }
        }
        let cores = cores.unwrap_or(threads);
        (
            apic >> cores,
            (apic & ((1 << cores) - 1)) >> threads,
            apic & ((1 << threads) - 1),
        )
    }

    #[test]
    fn a_machine_started_is_one_package_of_as_many_cores_as_processors_a_thread_each() {
        for amd in [false, true] {
            for count in [1, 2, 3, 4, 8, 64] {
                for id in 0..count {
                    let entries = shown(&supported(amd), id, count);
                    assert_eq!(
                        sits(&entries),
                        (0, id, 0),
                        "processor {id} of {count} on {}: package, core and thread",
                        if amd { "AMD" } else { "Intel" }
                    );
                    let cores = entries
                        .iter()
                        .find(|entry| entry.function == 0xb && entry.index == 1)
                        .expect("a level of cores");
                    assert_eq!((cores.ebx, cores.ecx), (count, (2 << 8) | 1));
                }
            }
        }
    }

    #[test]
    fn a_processor_placed_from_entries_saved_with_one_level_keeps_one_level() {
        let mut saved = vec![leaf(1, 0, 0), leaf(0xb, 0, 1)];
        place(&mut saved, 2, 4);
        assert_eq!(
            saved.len(),
            2,
            "no level is added to what a machine was started with"
        );
        assert_eq!(
            sits(&saved),
            (2, 0, 0),
            "as its processors started before were placed"
        );
    }

    #[test]
    fn the_firmware_starts_in_flat_32_bit_protected_mode() {
        let code = segment(PROTECTED_GDT[1], 1);
        assert_eq!(
            (code.l, code.db, code.present, code.type_, code.selector),
            (0, 1, 1, 0xb, 8)
        );
        assert_eq!((code.base, code.limit), (0, 0xffff_ffff));
        let data = segment(PROTECTED_GDT[2], 2);
        assert_eq!((data.db, data.type_, data.limit), (1, 0x3, 0xffff_ffff));
        let task = segment(PROTECTED_GDT[3], 3);
        assert_eq!((task.type_, task.present, task.unusable), (0xb, 1, 0));
    }

    #[test]
    fn a_code_segment_reads_back_as_long_mode() {
        let code = segment(gdt_entry(0xa09b, 0, 0xfffff), 1);
        assert_eq!(
            (code.l, code.db, code.present, code.type_, code.selector),
            (1, 0, 1, 0xb, 8)
        );
        assert_eq!(code.limit, 0xffff_ffff);
    }
}
