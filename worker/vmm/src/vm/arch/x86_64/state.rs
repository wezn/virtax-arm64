use anyhow::Context;
use kvm_bindings::{
    CpuId, KVM_IRQCHIP_IOAPIC, KVM_IRQCHIP_PIC_MASTER, KVM_IRQCHIP_PIC_SLAVE,
    KVM_MAX_CPUID_ENTRIES, Msrs, kvm_clock_data, kvm_cpuid_entry2, kvm_irqchip, kvm_msr_entry,
    kvm_vcpu_events, kvm_xsave,
};
use kvm_ioctls::{Cap, Kvm, VcpuFd, VmFd};
use zerocopy::{FromBytes, Immutable, IntoBytes};

use super::cpu;
use super::shown::Shown;
use crate::proto::saved;

const CHUNK: usize = 128;
const TSC: u32 = 0x10;
const TSC_DEADLINE: u32 = 0x6e0;
/// AMD's TSC ratio, whose reset value is 1.0 in its fixed point.
const TSC_RATIO: u32 = 0xc000_0104;
const PAT: u32 = 0x277;
const SMBASE: u32 = 0x9e;
const KVM_POLL_CONTROL: u32 = 0x4b56_4d05;

/// What MSR `index` holds on a processor KVM makes anew, the same on every
/// host: 0 for all but these. An MSR whose value on a new processor is the
/// host's own (its counters, its microcode, its clock) has none here: 0
/// stands for it, so that only a state holding 0 leaves it out.
fn reset_value(index: u32) -> u64 {
    match index {
        TSC_RATIO => 1 << 32,
        PAT => 0x0007_0406_0007_0406,
        SMBASE => 0x3_0000,
        KVM_POLL_CONTROL => 1,
        _ => 0,
    }
}
const CHIPS: [u32; 3] = [
    KVM_IRQCHIP_PIC_MASTER,
    KVM_IRQCHIP_PIC_SLAVE,
    KVM_IRQCHIP_IOAPIC,
];

fn bytes<T: IntoBytes + Immutable>(value: &T) -> Vec<u8> {
    value.as_bytes().to_vec()
}

fn read<T: FromBytes>(bytes: &[u8], what: &str) -> anyhow::Result<T> {
    T::read_from_bytes(bytes).map_err(|_| {
        anyhow::anyhow!(
            "the saved {what} has {} bytes where this vmm keeps {}",
            bytes.len(),
            size_of::<T>()
        )
    })
}

pub struct Host {
    msrs: Vec<u32>,
    cpuid: CpuId,
}

impl Host {
    pub fn new(kvm: &Kvm) -> anyhow::Result<Self> {
        let msrs = kvm
            .get_msr_index_list()
            .context("cannot list the processor's MSRs")?
            .as_slice()
            .to_vec();
        let cpuid = kvm.get_supported_cpuid(KVM_MAX_CPUID_ENTRIES)?;
        let xsave = kvm.check_extension_int(Cap::Xsave2);
        anyhow::ensure!(
            usize::try_from(xsave).unwrap_or(0) <= size_of::<kvm_xsave>(),
            "the processor's XSAVE area of {xsave} bytes is larger than this vmm keeps"
        );
        Ok(Self { msrs, cpuid })
    }
}

/// The MSRs this host's KVM takes: those a machine's state carries can be set
/// back here only when each is among them.
pub fn msrs_here() -> anyhow::Result<Vec<u32>> {
    Ok(Kvm::new()?
        .get_msr_index_list()
        .context("cannot list the processor's MSRs")?
        .as_slice()
        .to_vec())
}

/// The MSRs a machine's state carries when it is saved on this host: those
/// its KVM lists that a processor shown all this host has can be read. Read
/// once, on a processor of a machine of its own; none when that fails, and
/// then nothing is compared before a move.
pub fn msrs_carried() -> Vec<u32> {
    static CARRIED: std::sync::OnceLock<Vec<u32>> = std::sync::OnceLock::new();
    CARRIED
        .get_or_init(|| match read_carried() {
            Ok(carried) => carried,
            Err(error) => {
                tracing::warn!("the MSRs a machine's state carries here are not known, and are not compared before a move: {error:#}");
                Vec::new()
            }
        })
        .clone()
}

fn read_carried() -> anyhow::Result<Vec<u32>> {
    let kvm = Kvm::new()?;
    let host = Host::new(&kvm)?;
    let vm = kvm.create_vm()?;
    vm.create_irq_chip()?;
    let vcpu = vm.create_vcpu(0)?;
    vcpu.set_cpuid2(&host.cpuid)?;
    Ok(read_msrs(&vcpu, &host.msrs)?
        .into_iter()
        .map(|entry| entry.index)
        .collect())
}

fn read_msrs(vcpu: &VcpuFd, indices: &[u32]) -> anyhow::Result<Vec<kvm_msr_entry>> {
    let mut read = Vec::with_capacity(indices.len());
    let mut rest = indices;
    while !rest.is_empty() {
        let chunk = &rest[..rest.len().min(CHUNK)];
        let entries: Vec<_> = chunk
            .iter()
            .map(|&index| kvm_msr_entry {
                index,
                ..Default::default()
            })
            .collect();
        let mut msrs =
            Msrs::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let count = vcpu.get_msrs(&mut msrs)?.min(chunk.len());
        read.extend_from_slice(&msrs.as_slice()[..count]);
        rest = &rest[count..];
        if count < chunk.len() {
            rest = &rest[1..];
        }
    }
    Ok(read)
}

pub fn save_processor(vcpu: &VcpuFd, host: &Host) -> anyhow::Result<saved::Processor> {
    let mut last = std::time::Instant::now();
    let mut took = Vec::with_capacity(11);
    let mut step = |name: &'static str| {
        took.push(format!("{name}={}", last.elapsed().as_micros()));
        last = std::time::Instant::now();
    };
    let mp_state = vcpu.get_mp_state()?;
    step("mp_state");
    let regs = vcpu.get_regs()?;
    step("regs");
    let sregs = vcpu.get_sregs()?;
    step("sregs");
    let xsave = vcpu.get_xsave()?;
    step("xsave");
    let xcrs = vcpu.get_xcrs()?;
    step("xcrs");
    let debug_regs = vcpu.get_debug_regs()?;
    step("debug_regs");
    let lapic = vcpu.get_lapic()?;
    step("lapic");
    let tsc_khz = vcpu.get_tsc_khz().unwrap_or(0);
    step("tsc_khz");
    let cpuid = vcpu.get_cpuid2(KVM_MAX_CPUID_ENTRIES)?;
    step("cpuid");
    let msrs = read_msrs(vcpu, &host.msrs)?;
    step("msrs");
    let mut events = vcpu.get_vcpu_events()?;
    nmi_cut_short(&mut events);
    step("events");
    tracing::debug!(
        steps_us = took.join(" "),
        msrs = msrs.len(),
        "a processor's state is read"
    );
    Ok(saved::Processor {
        cpuid: cpuid.as_slice().iter().map(bytes).collect(),
        mp_state: bytes(&mp_state),
        regs: bytes(&regs),
        sregs: bytes(&sregs),
        xsave: bytes(&xsave),
        xcrs: bytes(&xcrs),
        debug_regs: bytes(&debug_regs),
        lapic: bytes(&lapic),
        msrs: msrs
            .iter()
            .map(|entry| saved::Msr {
                index: entry.index,
                data: entry.data,
            })
            .collect(),
        events: bytes(&events),
        tsc_khz,
        registers: Vec::new(),
    })
}

fn entries(saved: &saved::Processor) -> anyhow::Result<Vec<kvm_cpuid_entry2>> {
    saved
        .cpuid
        .iter()
        .map(|entry| read::<kvm_cpuid_entry2>(entry, "CPUID entry"))
        .collect()
}

/// What the machine whose processors are `saved` was shown, by any of them,
/// kept by it for life: on whichever host it is restored, it is shown this
/// again, and the restore asks the host for no more than this.
pub fn shown_saved<'a>(
    saved: impl IntoIterator<Item = &'a saved::Processor>,
) -> anyhow::Result<Shown> {
    let mut all = Vec::new();
    for processor in saved {
        all.extend(entries(processor)?);
    }
    Ok(Shown::of_machine(&all))
}

/// What a machine started here with `count` processors is shown.
pub fn shown_here(kvm: &Kvm, count: u8) -> anyhow::Result<Shown> {
    Ok(Shown::of_machine(
        cpu::cpuid(kvm, 0, u32::from(count))?.as_slice(),
    ))
}

/// The CPUID of processor `id` of `count` of the machine whose processor 0
/// is `first`: what `first` shows it, wherever it now runs.
fn placed_as(first: &saved::Processor, id: u8, count: u8) -> anyhow::Result<CpuId> {
    let mut entries = entries(first)?;
    cpu::place(&mut entries, u32::from(id), u32::from(count));
    CpuId::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))
}

/// Sets processor `id` of `count`, which the saved state does not hold, to
/// show the machine what `first`, its processor 0, shows it, so that it
/// shows no more when it is plugged in on a host that has more.
pub fn processor_as(
    vcpu: &VcpuFd,
    first: &saved::Processor,
    id: u8,
    count: u8,
) -> anyhow::Result<()> {
    vcpu.set_cpuid2(&placed_as(first, id, count)?)
        .context("this host does not take the machine's CPUID")?;
    count_as(vcpu, first)?;
    cpu::msrs(vcpu)?;
    cpu::local_interrupts(vcpu)
}

/// The rate, in kHz, at which a processor of the machine whose processor
/// was saved counting at `saved` is set to count, here where it would count
/// at `here`: none when it already counts so, or when the state is of a vmm
/// that did not keep it.
fn rate(saved: u32, here: Option<u32>) -> Option<u32> {
    (saved != 0 && here != Some(saved)).then_some(saved)
}

/// Sets `vcpu` to count time at the rate `saved` was saved counting at.
fn count_as(vcpu: &VcpuFd, saved: &saved::Processor) -> anyhow::Result<()> {
    if let Some(khz) = rate(saved.tsc_khz, vcpu.get_tsc_khz().ok()) {
        vcpu.set_tsc_khz(khz)
            .with_context(|| format!("this host cannot run the machine's clock at {khz} kHz"))?;
    }
    Ok(())
}

fn check_features(saved: &[kvm_cpuid_entry2], host: &CpuId) -> anyhow::Result<()> {
    let missing = Shown::of_machine(saved).lacks(&Shown::of_host(host));
    anyhow::ensure!(
        missing.is_empty(),
        "this host's processor lacks features the machine uses: {}",
        missing.join(", ")
    );
    Ok(())
}

/// An NMI whose delivery an exit cut short, as KVM keeps it itself
/// (`__vmx_complete_interrupts`, `svm_complete_interrupts`): injected, with
/// NMIs no longer blocked, as VM entry asks of an NMI injected. A hypervisor
/// under KVM may tell such an exit as one cut short in the delivery of an
/// exception of the NMI's vector, which KVM then reads back as that
/// exception and refuses to be set (KVM_SET_VCPU_EVENTS takes no exception
/// of vector 2): such events are made the NMI's where they are read, and
/// where a state an earlier vmm kept so is restored.
pub(super) fn nmi_cut_short(events: &mut kvm_vcpu_events) {
    if (events.exception.injected == 0 && events.exception.pending == 0)
        || events.exception.nr != NMI_VECTOR
    {
        return;
    }
    tracing::info!(
        exception_injected = events.exception.injected,
        exception_pending = events.exception.pending,
        nmi_injected = events.nmi.injected,
        nmi_pending = events.nmi.pending,
        nmi_masked = events.nmi.masked,
        "KVM gives an NMI as an exception of its vector, as a hypervisor under it tells one whose delivery was cut short: it is made the NMI injected"
    );
    events.exception = Default::default();
    events.exception_has_payload = 0;
    events.exception_payload = 0;
    events.nmi.injected = 1;
    events.nmi.masked = 0;
}

const NMI_VECTOR: u8 = 2;

pub fn restore_processor(
    vcpu: &VcpuFd,
    saved: &saved::Processor,
    host: &Host,
) -> anyhow::Result<()> {
    let entries = entries(saved)?;
    check_features(&entries, &host.cpuid)?;
    let cpuid = CpuId::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))?;
    vcpu.set_cpuid2(&cpuid)
        .context("this host does not take the machine's CPUID")?;
    count_as(vcpu, saved)?;
    vcpu.set_regs(&read(&saved.regs, "registers")?)
        .context("this host does not take the machine's registers")?;
    vcpu.set_sregs(&read(&saved.sregs, "special registers")?)
        .context("this host does not take the machine's special registers")?;
    // After the special registers: KVM makes a bootstrap processor at the
    // reset vector runnable as they are set, whatever state it was given.
    vcpu.set_mp_state(read(&saved.mp_state, "processor state")?)
        .context("this host does not take the machine's processor state")?;
    let xsave: kvm_xsave = read(&saved.xsave, "XSAVE area")?;
    // SAFETY: the area is a whole kvm_xsave, the size KVM_SET_XSAVE reads.
    unsafe { vcpu.set_xsave(&xsave) }
        .context("this host does not take the machine's XSAVE area")?;
    vcpu.set_xcrs(&read(&saved.xcrs, "extended control registers")?)
        .context("this host does not take the machine's extended control registers")?;
    vcpu.set_debug_regs(&read(&saved.debug_regs, "debug registers")?)
        .context("this host does not take the machine's debug registers")?;
    vcpu.set_lapic(&read(&saved.lapic, "local APIC")?)
        .context("this host does not take the machine's local APIC")?;
    // A state carries every MSR its host's KVM let be read, of features the
    // machine was shown or not. One this host's KVM does not list is left out
    // while it holds what a processor made anew holds: it can carry nothing
    // the machine reads. One that holds anything else refuses the restore.
    let (lacked, carried): (Vec<&saved::Msr>, Vec<&saved::Msr>) = saved
        .msrs
        .iter()
        .partition(|msr| !host.msrs.contains(&msr.index) && msr.data == reset_value(msr.index));
    if !lacked.is_empty() {
        let indices: Vec<String> = lacked
            .iter()
            .map(|msr| format!("{:#x}", msr.index))
            .collect();
        tracing::info!(
            msrs = %indices.join(", "),
            "MSRs of the machine's state that this host's KVM does not take hold their reset value and are left out"
        );
    }
    let mut msrs: Vec<_> = carried
        .into_iter()
        .map(|msr| kvm_msr_entry {
            index: msr.index,
            data: msr.data,
            ..Default::default()
        })
        .collect();
    msrs.sort_by_key(|entry| match entry.index {
        TSC => 0,
        TSC_DEADLINE => 2,
        _ => 1,
    });
    for chunk in msrs.chunks(CHUNK) {
        let wrapped = Msrs::from_entries(chunk).map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let written = vcpu
            .set_msrs(&wrapped)
            .context("this host does not take the machine's MSRs")?;
        if let Some(refused) = chunk.get(written) {
            return Err(crate::vm::NotTaken(format!("MSR {:#x}", refused.index)).into());
        }
    }
    let mut events: kvm_vcpu_events = read(&saved.events, "pending events")?;
    nmi_cut_short(&mut events);
    vcpu.set_vcpu_events(&events)
        .context("this host does not take the machine's pending events")?;
    Ok(())
}

/// What a machine counts its time by, read when its processors are held
/// still: the clock KVM gives it (kvm-clock), and each processor's TSC, the
/// offset KVM adds to the host's to make it, and its TSC deadline. The
/// guest's clock and timers are made of these, whichever of kvm-clock and
/// the TSC its kernel reads. Put back at the resume (`run_on`), they leave
/// the time it was held out, as a restore does for a hibernation; put back
/// before a save while held, they leave it out of the state saved too.
pub struct Still {
    clock: kvm_clock_data,
    processors: Vec<Held>,
}

/// KVM_VCPU_TSC_OFFSET is in every KVM since Linux 5.16, and the host
/// module takes no kernel before 6.17, so a host virtax runs on has it: a
/// processor without it is an error, and the machine counts the pause.
struct Held {
    tsc: u64,
    deadline: u64,
    offset: u64,
}

/// KVM_SET_DEVICE_ATTR and KVM_GET_DEVICE_ATTR, each _IOW(KVMIO, 0xe1 and
/// 0xe2, struct kvm_device_attr): on a vcpu they set and read its TSC offset
/// (KVM_VCPU_TSC_CTRL, KVM_VCPU_TSC_OFFSET), which kvm-ioctls gives on arm64
/// only. A write of the TSC itself, as a restore does, is no use on a
/// machine that ran on: KVM takes a value within a second of the TSC it
/// expects for the processors' own and keeps their offset.
const SET_DEVICE_ATTR: libc::c_ulong = 0x4018_aee1;
const GET_DEVICE_ATTR: libc::c_ulong = 0x4018_aee2;

fn tsc_offset(vcpu: &VcpuFd, request: libc::c_ulong, offset: &mut u64) -> std::io::Result<()> {
    let attr = kvm_bindings::kvm_device_attr {
        flags: 0,
        group: kvm_bindings::KVM_VCPU_TSC_CTRL,
        attr: u64::from(kvm_bindings::KVM_VCPU_TSC_OFFSET),
        addr: std::ptr::from_mut(offset) as u64,
    };
    // SAFETY: the attribute names a u64 that outlives the call, which KVM
    // reads or writes and nothing else.
    let done = unsafe {
        libc::ioctl(
            std::os::fd::AsRawFd::as_raw_fd(vcpu),
            request,
            &raw const attr,
        )
    };
    if done < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn tsc_and_deadline(vcpu: &VcpuFd) -> anyhow::Result<(u64, u64)> {
    let mut msrs = Msrs::from_entries(&[
        kvm_msr_entry {
            index: TSC,
            ..Default::default()
        },
        kvm_msr_entry {
            index: TSC_DEADLINE,
            ..Default::default()
        },
    ])
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let read = vcpu
        .get_msrs(&mut msrs)
        .context("cannot read a processor's TSC")?;
    anyhow::ensure!(read == 2, "a processor's TSC reads {read} of its 2 MSRs");
    let entries = msrs.as_slice();
    Ok((entries[0].data, entries[1].data))
}

/// Sets the helper processor (one the machine is never told of, and that
/// never runs, which puts its memory back in sight: `vm::refill`) to count
/// time as `first`, the machine's processor 0, does: its CPUID (which sets
/// how deep KVM's tables for it are), its TSC's rate and its TSC offset.
/// KVM keeps the clock it gives a machine (kvm-clock's masterclock) only
/// while every processor it has counts the TSC alike, the helper among
/// them: after each write of the processors' TSCs (a start, a restore, a
/// resume), the helper is set as processor 0 is.
/// Each part is set whatever becomes of the one before, so that a CPUID KVM
/// refuses still leaves the TSC as the machine's: the first that failed is
/// answered.
pub fn follow(helper: &VcpuFd, first: &VcpuFd) -> anyhow::Result<()> {
    let cpuid = first
        .get_cpuid2(KVM_MAX_CPUID_ENTRIES)
        .context("cannot read processor 0's CPUID")
        .and_then(|cpuid| {
            helper
                .set_cpuid2(&cpuid)
                .context("the helper does not take processor 0's CPUID")
        });
    cpuid.and(follow_clock(helper, first))
}

/// Gives `helper` processor 0's TSC rate and offset: what [`follow`] sets
/// whatever KVM does with the CPUID, and what is set again after each set
/// of the processors' TSCs (a resume, a save while held).
pub fn follow_clock(helper: &VcpuFd, first: &VcpuFd) -> anyhow::Result<()> {
    let rate = match first.get_tsc_khz() {
        Ok(khz) if helper.get_tsc_khz().ok() != Some(khz) => helper
            .set_tsc_khz(khz)
            .context("the helper does not take processor 0's TSC rate"),
        _ => Ok(()),
    };
    let mut offset = 0;
    let offset = tsc_offset(first, GET_DEVICE_ATTR, &mut offset)
        .context("cannot read processor 0's TSC offset")
        .and_then(|()| {
            tsc_offset(helper, SET_DEVICE_ATTR, &mut offset)
                .context("the helper does not take processor 0's TSC offset")
        });
    rate.and(offset)
}

/// Sets the machine's clock again as `run_on` set it, once the helper has
/// taken processor 0's TSC after it: KVM works its masterclock out at a set
/// of the clock, and otherwise only as the processor whose TSC write matched
/// them all next enters the guest, which the helper, never run, never does.
pub fn clock_again(vm: &VmFd, still: &Still) -> anyhow::Result<()> {
    let mut clock = still.clock;
    clock.flags = 0;
    vm.set_clock(&clock)
        .context("cannot set the machine's clock again")
}

/// Sets the machine's clock again to what it reads, once the helper has
/// taken processor 0's TSC at a start or a restore: for the reason
/// [`clock_again`] gives. The clock is set to the value it had a moment
/// before, which no guest sees: none has run since.
pub fn clock_set_again(vm: &VmFd) -> anyhow::Result<()> {
    let mut clock = vm.get_clock().context("cannot read the machine's clock")?;
    clock.flags = 0;
    vm.set_clock(&clock)
        .context("cannot set the machine's clock again")
}

pub fn still(vm: &VmFd, vcpus: &[&VcpuFd]) -> anyhow::Result<Still> {
    let clock = vm.get_clock().context("cannot read the machine's clock")?;
    let processors = vcpus
        .iter()
        .map(|vcpu| {
            let mut offset = 0;
            tsc_offset(vcpu, GET_DEVICE_ATTR, &mut offset)
                .context("cannot read a processor's TSC offset")?;
            let (tsc, deadline) = tsc_and_deadline(vcpu)?;
            Ok(Held {
                tsc,
                deadline,
                offset,
            })
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(Still { clock, processors })
}

/// Puts the clocks `still` read back: each processor's TSC offset less what
/// the first processor's TSC ran since (one amount for all, so that
/// processors that were in step stay in step, as KVM's own clock asks),
/// then each one's deadline, which KVM arms again from the TSC as it is
/// now, then the clock KVM gives the machine, as a restore sets it.
pub fn run_on(vm: &VmFd, vcpus: &[&VcpuFd], still: &Still) -> anyhow::Result<()> {
    if let (Some(first), Some(held)) = (vcpus.first(), still.processors.first()) {
        let (now, _) = tsc_and_deadline(first)?;
        let ran = now.wrapping_sub(held.tsc);
        for (vcpu, held) in vcpus.iter().zip(&still.processors) {
            let mut offset = held.offset.wrapping_sub(ran);
            tsc_offset(vcpu, SET_DEVICE_ATTR, &mut offset)
                .context("cannot set a processor's TSC back")?;
        }
    }
    // Only a TSC-deadline timer is carried so: its deadline is a TSC value,
    // which goes back with the TSC. A guest on the local APIC's one-shot or
    // periodic mode has its timer counted in the host's time by KVM: it runs
    // on through the pause and fires at the resume. Our guest's kernel takes
    // the deadline mode, which the vmm offers every machine (`cpu::place`).
    for (vcpu, held) in vcpus.iter().zip(&still.processors) {
        let msrs = Msrs::from_entries(&[kvm_msr_entry {
            index: TSC_DEADLINE,
            data: held.deadline,
            ..Default::default()
        }])
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let written = vcpu
            .set_msrs(&msrs)
            .context("cannot set a processor's TSC deadline back")?;
        anyhow::ensure!(
            written == 1,
            "a processor does not take its TSC deadline back"
        );
    }
    let mut clock = still.clock;
    clock.flags = 0;
    vm.set_clock(&clock)
        .context("cannot set the machine's clock back")?;
    Ok(())
}

/// The interrupt controllers, read before the processors (see `save_chips`).
pub struct Early(Vec<Vec<u8>>);

pub fn chips_early(vm: &VmFd, _irqchip: &super::Irqchip) -> anyhow::Result<Early> {
    let irqchips = CHIPS
        .iter()
        .map(|&chip_id| {
            let mut chip = kvm_irqchip {
                chip_id,
                ..Default::default()
            };
            vm.get_irqchip(&mut chip)?;
            Ok(bytes(&chip))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(Early(irqchips))
}

/// The machine's chips: its interrupt controllers as `early` read them,
/// before the processors, and its clock now.
pub fn save_chips(
    vm: &VmFd,
    _irqchip: &super::Irqchip,
    early: Early,
) -> anyhow::Result<saved::Chips> {
    let clock = vm.get_clock()?;
    Ok(saved::Chips {
        clock: bytes(&clock),
        irqchips: early.0,
        gic: Vec::new(),
        interrupt_controller: saved::InterruptController::GicV3.into(),
    })
}

pub fn restore_chips(
    vm: &VmFd,
    _irqchip: &super::Irqchip,
    saved: &saved::Chips,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        saved.irqchips.len() == CHIPS.len(),
        "the state has {} interrupt controllers where a machine has {}",
        saved.irqchips.len(),
        CHIPS.len()
    );
    for (chip, &chip_id) in saved.irqchips.iter().zip(&CHIPS) {
        let chip: kvm_irqchip = read(chip, "interrupt controller")?;
        anyhow::ensure!(
            chip.chip_id == chip_id,
            "the state's interrupt controllers are out of order"
        );
        vm.set_irqchip(&chip)?;
    }
    let mut clock: kvm_clock_data = read(&saved.clock, "clock")?;
    clock.flags = 0;
    vm.set_clock(&clock)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(function: u32, ecx: u32, edx: u32) -> kvm_cpuid_entry2 {
        kvm_cpuid_entry2 {
            function,
            ecx,
            edx,
            ..Default::default()
        }
    }

    #[test]
    fn a_feature_the_host_lacks_keeps_the_machine_from_carrying_on() {
        let host = CpuId::from_entries(&[entry(1, 0b0110, 0)]).expect("a CPUID fits");
        assert!(check_features(&[entry(1, 0b0010, 0)], &host).is_ok());
        let refused =
            check_features(&[entry(1, 0b1010, 0)], &host).expect_err("the host lacks bit 3");
        assert!(refused.to_string().contains("0x8"), "{refused}");
    }

    #[test]
    fn a_machine_restored_keeps_what_it_was_shown_where_it_started_not_what_this_host_shows() {
        let older = [entry(1, 0b0010, 0)];
        let saved = saved::Processor {
            cpuid: older.iter().map(bytes).collect(),
            ..Default::default()
        };
        let host = CpuId::from_entries(&[entry(1, 0b0110, 0b1)]).expect("a CPUID fits");
        let kept = shown_saved([&saved]).expect("its CPUID reads");
        assert_eq!(kept, Shown::of_machine(&older));
        assert_ne!(kept, Shown::of_machine(host.as_slice()));
        assert!(kept.lacks(&Shown::of_host(&host)).is_empty());
    }

    /// A machine started on this vmm, as KVM lists leaf 0xb (its first
    /// level alone), and carried to a worker of the build before (the mixed
    /// window of a roll): there it is restored from its saved entries and
    /// a processor it is given is placed from processor 0's, by the same
    /// `placed_as` and `place` the build before has. It keeps its levels:
    /// one package of as many cores as processors, a thread each.
    #[test]
    fn a_machine_started_here_and_carried_to_the_build_before_keeps_its_levels_and_gives_a_processor_them()
     {
        let supported = [
            entry(1, 0, 0),
            kvm_cpuid_entry2 {
                function: 0xb,
                flags: 1,
                ..Default::default()
            },
        ];
        let first = saved::Processor {
            cpuid: cpu::shown(&supported, 0, 4).iter().map(bytes).collect(),
            ..Default::default()
        };
        let restored = entries(&first).expect("its CPUID reads");
        let levels = |entries: &[kvm_cpuid_entry2]| {
            let mut levels: Vec<_> = entries
                .iter()
                .filter(|entry| entry.function == 0xb)
                .map(|entry| {
                    (
                        entry.index,
                        entry.eax,
                        entry.ebx,
                        entry.ecx >> 8 & 0xff,
                        entry.edx,
                    )
                })
                .collect();
            levels.sort_unstable();
            levels
        };
        assert_eq!(
            levels(&restored),
            vec![(0, 0, 1, 1, 0), (1, 2, 4, 2, 0), (2, 0, 0, 0, 0)],
            "processor 0 is restored with its three levels"
        );
        for (id, count) in [(3, 4), (7, 8)] {
            let given = placed_as(&first, id, count).expect("its CPUID reads");
            assert_eq!(
                levels(given.as_slice()),
                vec![
                    (0, 0, 1, 1, u32::from(id)),
                    (
                        1,
                        cpu::width(u32::from(count)),
                        u32::from(count),
                        2,
                        u32::from(id)
                    ),
                    (2, 0, 0, 0, u32::from(id)),
                ],
                "processor {id} of {count}, given after the move, is a core of the one package"
            );
        }
    }

    #[test]
    fn a_processor_given_after_a_restore_shows_what_processor_0_was_shown_not_what_this_host_shows()
    {
        let older = [
            kvm_cpuid_entry2 {
                function: 1,
                ebx: 2 << 16,
                ecx: 0b0010,
                ..Default::default()
            },
            kvm_cpuid_entry2 {
                function: 0xb,
                index: 1,
                ..Default::default()
            },
        ];
        let first = saved::Processor {
            cpuid: older.iter().map(bytes).collect(),
            ..Default::default()
        };
        let host = CpuId::from_entries(&[entry(1, 0b0110, 0b1)]).expect("a CPUID fits");
        let given = placed_as(&first, 1, 2).expect("its CPUID reads");
        let shown = Shown::of_machine(given.as_slice());
        assert_eq!(shown, shown_saved([&first]).expect("its CPUID reads"));
        assert_ne!(shown, Shown::of_machine(host.as_slice()));
        let leaf = |function| {
            given
                .as_slice()
                .iter()
                .find(|entry| entry.function == function)
                .copied()
                .expect("the leaf is kept")
        };
        assert_eq!(leaf(1).ebx >> 24, 1);
        assert_eq!(leaf(0xb).edx, 1);
    }

    #[test]
    fn a_processor_given_after_a_restore_counts_time_at_processor_0_s_saved_rate_not_this_host_s() {
        let first = saved::Processor {
            tsc_khz: 2_100_000,
            ..Default::default()
        };
        let other_host = Some(3_000_000);
        assert_eq!(rate(first.tsc_khz, other_host), Some(2_100_000));
        assert_eq!(
            rate(first.tsc_khz, Some(2_100_000)),
            None,
            "a host that counts so already is left as it is"
        );
        assert_eq!(
            rate(0, other_host),
            None,
            "a state of a vmm that kept no rate leaves the host's"
        );
    }

    /// An NMI that KVM reads back as an exception of its vector, injected or
    /// pending, is made the NMI injected with NMIs no longer blocked; any
    /// other exception, and events with none, are left as they are.
    #[test]
    fn an_nmi_read_as_its_vector_s_exception_is_made_the_nmi_injected() {
        let mut events = kvm_vcpu_events::default();
        events.exception.injected = 1;
        events.exception.nr = 2;
        events.nmi.masked = 1;
        events.nmi.pending = 1;
        events.interrupt.shadow = 0;
        nmi_cut_short(&mut events);
        assert_eq!(
            (
                events.exception.injected,
                events.exception.pending,
                events.exception.nr
            ),
            (0, 0, 0)
        );
        assert_eq!((events.nmi.injected, events.nmi.masked), (1, 0));
        assert_eq!(events.nmi.pending, 1, "an NMI not yet begun stays pending");
        let mut pending = kvm_vcpu_events::default();
        pending.exception.pending = 1;
        pending.exception.nr = 2;
        nmi_cut_short(&mut pending);
        assert_eq!((pending.exception.pending, pending.nmi.injected), (0, 1));
        for nr in [0u8, 1, 3, 6, 13, 14] {
            let mut other = kvm_vcpu_events::default();
            other.exception.injected = 1;
            other.exception.nr = nr;
            other.exception.has_error_code = 1;
            other.exception.error_code = 7;
            other.nmi.masked = 1;
            let before = other;
            nmi_cut_short(&mut other);
            assert_eq!(other, before, "exception {nr} is left as it is");
        }
        let mut none = kvm_vcpu_events::default();
        none.exception.nr = 2;
        let before = none;
        nmi_cut_short(&mut none);
        assert_eq!(
            none, before,
            "a vector with nothing injected or pending is no NMI"
        );
    }

    /// On a real vcpu: a state whose events hold an NMI as an injected
    /// exception of its vector, NMIs still blocked (as a hypervisor under KVM
    /// may tell an NMI whose delivery an exit cut short, and as a vmm before
    /// this one kept it), is restored, and its processor takes the NMI: the
    /// first thing it runs is its NMI handler.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_state_holding_an_nmi_as_its_vector_s_exception_restores_and_takes_it() {
        const SIZE: usize = 0x10000;
        const LOOP: u64 = 0x500;
        const HANDLER: u64 = 0x1000;
        let kvm = Kvm::new().expect("KVM");
        // SAFETY: a fresh anonymous mapping, unmapped once the test is done.
        let memory = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                SIZE,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(memory, libc::MAP_FAILED);
        let guest = memory.cast::<u8>();
        // SAFETY: every offset lies inside the mapping.
        unsafe {
            // The real-mode IVT's entry for vector 2: offset HANDLER, segment 0.
            guest.add(8).cast::<u16>().write_unaligned(HANDLER as u16);
            guest.add(10).cast::<u16>().write_unaligned(0);
            // At the handler: mov al, 0x5a; out 0x80, al; jmp $. Where the
            // processor runs: out 0x81, al; jmp back, so that a processor
            // that never takes the NMI says so.
            for (at, byte) in [0xb0u8, 0x5a, 0xe6, 0x80, 0xeb, 0xfe]
                .into_iter()
                .enumerate()
            {
                guest.add(HANDLER as usize + at).write(byte);
            }
            for (at, byte) in [0xe6u8, 0x81, 0xeb, 0xfc].into_iter().enumerate() {
                guest.add(LOOP as usize + at).write(byte);
            }
        }
        let made = || {
            let vm = kvm.create_vm().expect("a VM");
            super::super::create(&vm, crate::fitting::InterruptController::GicV3, 1)
                .expect("its interrupt controllers");
            let region = kvm_bindings::kvm_userspace_memory_region {
                slot: 0,
                flags: 0,
                guest_phys_addr: 0,
                memory_size: SIZE as u64,
                userspace_addr: memory as u64,
            };
            // SAFETY: the mapping outlives both VMs.
            unsafe { vm.set_user_memory_region(region) }.expect("its memory");
            vm
        };
        let host = Host::new(&kvm).expect("the host");
        let saving = made();
        let first = saving.create_vcpu(0).expect("processor 0");
        first
            .set_cpuid2(&cpu::cpuid(&kvm, 0, 1).expect("this host's CPUID"))
            .expect("KVM takes it");
        cpu::msrs(&first).expect("its MSRs");
        let mut sregs = first.get_sregs().expect("its special registers");
        sregs.cs.base = 0;
        sregs.cs.selector = 0;
        first.set_sregs(&sregs).expect("set");
        let mut regs = first.get_regs().expect("its registers");
        regs.rip = LOOP;
        regs.rflags = 2;
        regs.rsp = 0x8000;
        first.set_regs(&regs).expect("set");
        let mut saved = save_processor(&first, &host).expect("processor 0 is saved");
        let mut events: kvm_vcpu_events =
            read(&saved.events, "pending events").expect("its events");
        events.exception.injected = 1;
        events.exception.nr = 2;
        events.nmi.injected = 0;
        events.nmi.masked = 1;
        saved.events = bytes(&events);

        let restoring = made();
        let mut zero = restoring.create_vcpu(0).expect("processor 0");
        restore_processor(&zero, &saved, &host).expect("a state holding the NMI so is restored");
        let taken = zero.get_vcpu_events().expect("its events");
        assert_eq!(
            (
                taken.exception.injected,
                taken.nmi.injected,
                taken.nmi.masked
            ),
            (0, 1, 0),
            "the NMI is injected, as KVM keeps one cut short"
        );
        match zero.run().expect("the processor runs") {
            kvm_ioctls::VcpuExit::IoOut(0x80, data) => {
                assert_eq!(data, [0x5a], "its NMI handler ran");
            }
            other => panic!("the processor did not take the NMI first: {other:?}"),
        }
        let regs = zero.get_regs().expect("its registers");
        assert_eq!(regs.rip, HANDLER + 2, "it is at its NMI handler's out");
        drop(zero);
        drop(restoring);
        drop(first);
        drop(saving);
        // SAFETY: the mapping made above, no VM using it any more.
        unsafe { libc::munmap(memory, SIZE) };
    }

    /// On KVM: the clock KVM gives a machine and its processors' TSCs, read
    /// when it is held still and set back after a while, read as they did
    /// then, and go on from there.
    /// A bootstrap processor saved halted with its registers at the reset
    /// vector (as a machine that halted processor 0 there) is restored halted:
    /// its special registers are set before its state, since KVM makes such a
    /// processor runnable as its special registers are set.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_bootstrap_processor_saved_halted_at_the_reset_vector_is_restored_halted() {
        let kvm = Kvm::new().expect("KVM");
        let host = Host::new(&kvm).expect("the host");
        let made = || {
            let vm = kvm.create_vm().expect("a VM");
            super::super::create(&vm, crate::fitting::InterruptController::GicV3, 1)
                .expect("its interrupt controllers");
            vm
        };
        let saving = made();
        let first = saving.create_vcpu(0).expect("processor 0");
        first
            .set_cpuid2(&cpu::cpuid(&kvm, 0, 1).expect("this host's CPUID"))
            .expect("KVM takes it");
        let regs = first.get_regs().expect("its registers");
        let sregs = first.get_sregs().expect("its special registers");
        assert_eq!(
            (regs.rip, sregs.cs.selector, sregs.cs.base),
            (0xfff0, 0xf000, 0xffff_0000),
            "a processor made anew is at the reset vector"
        );
        let mut saved = save_processor(&first, &host).expect("processor 0 is saved");
        saved.mp_state = bytes(&kvm_bindings::kvm_mp_state {
            mp_state: kvm_bindings::KVM_MP_STATE_HALTED,
        });

        let restoring = made();
        let zero = restoring.create_vcpu(0).expect("processor 0");
        restore_processor(&zero, &saved, &host).expect("restored");
        assert_eq!(
            zero.get_mp_state().expect("its state").mp_state,
            kvm_bindings::KVM_MP_STATE_HALTED,
            "it is restored halted, as it was saved"
        );
    }

    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_the_clocks_set_back_after_a_hold_leave_the_hold_out() {
        let kvm = Kvm::new().expect("KVM");
        let vm = kvm.create_vm().expect("a VM");
        super::super::create(&vm, crate::fitting::InterruptController::GicV3, 1)
            .expect("its interrupt controllers");
        let vcpus: Vec<VcpuFd> = (0..2u8)
            .map(|id| {
                let vcpu = vm.create_vcpu(u64::from(id)).expect("a processor");
                vcpu.set_cpuid2(&cpu::cpuid(&kvm, u32::from(id), 2).expect("this host's CPUID"))
                    .expect("KVM takes it");
                cpu::msrs(&vcpu).expect("its MSRs");
                vcpu
            })
            .collect();
        let held: Vec<&VcpuFd> = vcpus.iter().collect();
        let tsc = |vcpu: &VcpuFd| {
            let mut msrs = Msrs::from_entries(&[kvm_msr_entry {
                index: TSC,
                ..Default::default()
            }])
            .expect("one MSR");
            vcpu.get_msrs(&mut msrs).expect("the TSC reads");
            msrs.as_slice()[0].data
        };
        let stable = |vm: &VmFd| {
            vm.get_clock().expect("the clock reads").flags & kvm_bindings::KVM_CLOCK_TSC_STABLE
        };
        // KVM works out its masterclock when the clock is set, as the hold's
        // end sets it: a new machine whose clock was never set reads 0 on
        // every host. So the clock is set once first, and what it reads then
        // says whether this host's KVM keeps a masterclock at all (its own
        // clocksource the TSC).
        let clock = vm.get_clock().expect("the clock reads");
        vm.set_clock(&kvm_clock_data {
            clock: clock.clock,
            ..Default::default()
        })
        .expect("the clock is set");
        let masterclock = stable(&vm) != 0;
        if !masterclock {
            crate::lacking::lacks(
                "this host's KVM keeps no masterclock (its clocksource is not the TSC): that a hold leaves the clock stable, and that each processor's TSC goes on from where it was held, are not tested here",
            );
        }
        let still = still(&vm, &held).expect("read");
        let khz = u64::from(vcpus[0].get_tsc_khz().expect("its rate"));
        std::thread::sleep(std::time::Duration::from_millis(300));
        run_on(&vm, &held, &still).expect("set back");
        let clock = vm.get_clock().expect("the clock reads").clock;
        assert!(
            clock >= still.clock.clock && clock - still.clock.clock < 10_000_000,
            "the clock goes on from where it was held, not 300 ms later: {} then {clock} ns",
            still.clock.clock
        );
        let (first, second) = (tsc(&vcpus[0]), tsc(&vcpus[1]));
        assert!(
            second.abs_diff(first) < khz,
            "the processors' TSCs stay in step: {first} and {second}"
        );
        if masterclock {
            assert_ne!(
                stable(&vm),
                0,
                "on a host whose KVM keeps a masterclock, the clocks set back after a hold leave KVM's clock stable (KVM_CLOCK_TSC_STABLE)"
            );
        }
        // A host with no masterclock may move a processor's TSC as its
        // thread is taken up on another of the host's processors: what it
        // reads after the set-back need not follow what was held.
        if masterclock {
            for (vcpu, held) in vcpus.iter().zip(&still.processors) {
                let (now, was) = (tsc(vcpu), held.tsc);
                assert!(
                    now >= was && now - was < khz * 10,
                    "each TSC goes on from where it was held, not 300 ms later: {was} then {now} at {khz} kHz"
                );
            }
        }
    }

    /// On KVM: the helper of a machine's refill (`vm::refill`), set as
    /// processor 0 after each write of the processors' TSCs (a start, a
    /// restore, a resume), leaves the clock KVM gives the machine (kvm-clock's
    /// masterclock, KVM_CLOCK_TSC_STABLE) as a machine without it has it, also
    /// when it is given processor 0's rate and offset and not its CPUID; a
    /// helper left out of a write turns it off.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_the_refill_s_helper_keeps_the_machine_s_clock_at_a_start_a_restore_and_a_resume() {
        let kvm = Kvm::new().expect("KVM");
        let host = Host::new(&kvm).expect("the host");
        let machine = |helper: bool| {
            let vm = kvm.create_vm().expect("a VM");
            super::super::create(&vm, crate::fitting::InterruptController::GicV3, 2)
                .expect("its interrupt controllers");
            let vcpus: Vec<VcpuFd> = (0..2u8)
                .map(|id| {
                    let vcpu = vm.create_vcpu(u64::from(id)).expect("a processor");
                    vcpu.set_cpuid2(
                        &cpu::cpuid(&kvm, u32::from(id), 2).expect("this host's CPUID"),
                    )
                    .expect("KVM takes it");
                    cpu::msrs(&vcpu).expect("its MSRs");
                    vcpu
                })
                .collect();
            let helper = helper.then(|| vm.create_vcpu(2).expect("the helper"));
            (vm, vcpus, helper)
        };
        // KVM works its masterclock out again when its clock is set.
        let stable = |vm: &VmFd| {
            let mut clock = vm.get_clock().expect("the clock reads");
            clock.flags = 0;
            vm.set_clock(&clock).expect("the clock is set");
            vm.get_clock().expect("the clock reads").flags & kvm_bindings::KVM_CLOCK_TSC_STABLE != 0
        };
        let (without, _, _) = machine(false);
        if !stable(&without) {
            crate::lacking::lacks(
                "this host's KVM keeps no masterclock for any machine (its own clocksource is not the TSC): nothing to compare",
            );
            return;
        }

        // A start: made, and set as processor 0.
        let (vm, vcpus, helper) = machine(true);
        let helper = helper.expect("a helper");
        follow(&helper, &vcpus[0]).expect("set as processor 0");
        assert!(stable(&vm), "at a start, with the helper made");

        // A restore of processors that counted a long while: their TSCs are
        // far from what KVM gave the helper as it was made.
        let saved: Vec<saved::Processor> = vcpus
            .iter()
            .map(|vcpu| {
                let mut saved = save_processor(vcpu, &host).expect("saved");
                for msr in &mut saved.msrs {
                    if msr.index == TSC {
                        msr.data = 9_000_000_000_000_000;
                    }
                }
                saved
            })
            .collect();
        for follows in [false, true] {
            let (vm, restored, helper) = machine(true);
            let helper = helper.expect("a helper");
            for (vcpu, saved) in restored.iter().zip(&saved) {
                restore_processor(vcpu, saved, &host).expect("restored");
            }
            if follows {
                follow(&helper, &restored[0]).expect("set as processor 0");
            }
            assert_eq!(
                stable(&vm),
                follows,
                "at a restore, the helper set as processor 0: {follows}"
            );
        }

        // A helper whose CPUID KVM refused: `follow` sets its rate and offset
        // all the same, and the clock stays as it was, at a start and at a
        // restore.
        let (vm, vcpus, helper) = machine(true);
        let helper = helper.expect("a helper");
        follow_clock(&helper, &vcpus[0]).expect("its rate and offset");
        assert!(
            stable(&vm),
            "at a start, the helper given processor 0's rate and offset and no CPUID"
        );
        let (vm, restored, helper) = machine(true);
        let helper = helper.expect("a helper");
        for (vcpu, saved) in restored.iter().zip(&saved) {
            restore_processor(vcpu, saved, &host).expect("restored");
        }
        follow_clock(&helper, &restored[0]).expect("its rate and offset");
        assert!(
            stable(&vm),
            "at a restore, the helper given processor 0's rate and offset and no CPUID"
        );

        // A resume: the clocks read at the hold and set back, the helper among
        // the processors or not.
        for among in [false, true] {
            let (vm, vcpus, helper) = machine(true);
            let helper = helper.expect("a helper");
            follow(&helper, &vcpus[0]).expect("set as processor 0");
            let mut clocked: Vec<&VcpuFd> = vcpus.iter().collect();
            if among {
                clocked.push(&helper);
            }
            let held = still(&vm, &clocked).expect("read");
            std::thread::sleep(std::time::Duration::from_millis(50));
            run_on(&vm, &clocked, &held).expect("set back");
            assert_eq!(
                stable(&vm),
                among,
                "at a resume, the helper among the processors: {among}"
            );
        }
    }

    /// Two processors and a helper, made as a machine's are, the helper set
    /// as processor 0 at the start: their VM, the processors, the helper.
    fn helped(kvm: &Kvm) -> (VmFd, Vec<VcpuFd>, VcpuFd) {
        let vm = kvm.create_vm().expect("a VM");
        super::super::create(&vm, crate::fitting::InterruptController::GicV3, 2)
            .expect("its interrupt controllers");
        let vcpus: Vec<VcpuFd> = (0..2u8)
            .map(|id| {
                let vcpu = vm.create_vcpu(u64::from(id)).expect("a processor");
                vcpu.set_cpuid2(&cpu::cpuid(kvm, u32::from(id), 2).expect("this host's CPUID"))
                    .expect("KVM takes it");
                cpu::msrs(&vcpu).expect("its MSRs");
                vcpu
            })
            .collect();
        let helper = vm.create_vcpu(2).expect("the helper");
        follow(&helper, &vcpus[0]).expect("set as processor 0");
        (vm, vcpus, helper)
    }

    fn msr(vcpu: &VcpuFd, index: u32) -> u64 {
        let mut msrs = Msrs::from_entries(&[kvm_msr_entry {
            index,
            ..Default::default()
        }])
        .expect("one MSR");
        assert_eq!(vcpu.get_msrs(&mut msrs).expect("it reads"), 1);
        msrs.as_slice()[0].data
    }

    /// On KVM: the helper of a machine's refill is a favour to its clocks,
    /// never a condition. One whose every call fails (here its file is made
    /// /dev/null under it) leaves a set-back after a hold (a resume, a save
    /// while held) as one without a refill: the processors' TSCs go on from
    /// where they were held, their deadlines are set back, KVM's clock goes
    /// on from the hold, and the clocks read again after it, as a save does.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_helper_whose_clock_cannot_be_set_leaves_a_set_back_as_without_it() {
        use std::os::fd::AsRawFd;
        let kvm = Kvm::new().expect("KVM");
        let (vm, vcpus, helper) = helped(&kvm);
        let null = std::fs::File::open("/dev/null").expect("/dev/null");
        // SAFETY: dup2 onto the helper's own open descriptor: it stays open,
        // now /dev/null, and is closed once, by the helper's drop.
        assert!(unsafe { libc::dup2(null.as_raw_fd(), helper.as_raw_fd()) } >= 0);
        assert!(
            follow_clock(&helper, &vcpus[0]).is_err(),
            "its clock cannot be set"
        );
        let held: Vec<&VcpuFd> = vcpus.iter().collect();
        let deadlines: Vec<u64> = vcpus
            .iter()
            .map(|vcpu| {
                // Its local APIC's timer in TSC-deadline mode, unmasked: KVM
                // takes a deadline only then.
                let mut lapic = vcpu.get_lapic().expect("its local APIC");
                let lvtt = (0xec_u32 | (0b10 << 17)).to_le_bytes();
                for (at, byte) in lvtt.iter().enumerate() {
                    lapic.regs[0x320 + at] = i8::from_le_bytes([*byte]);
                }
                vcpu.set_lapic(&lapic).expect("its local APIC is set");
                let deadline = msr(vcpu, TSC).wrapping_add(1 << 40);
                let msrs = Msrs::from_entries(&[kvm_msr_entry {
                    index: TSC_DEADLINE,
                    data: deadline,
                    ..Default::default()
                }])
                .expect("one MSR");
                assert_eq!(vcpu.set_msrs(&msrs).expect("it is set"), 1);
                deadline
            })
            .collect();
        let still = still(&vm, &held).expect("read");
        let khz = u64::from(vcpus[0].get_tsc_khz().expect("its rate"));
        std::thread::sleep(std::time::Duration::from_millis(300));
        crate::vm::set_back(&vm, &held, Some(&helper), &still)
            .expect("set back, the helper's failure said and no more");
        let clock = vm.get_clock().expect("the clock reads").clock;
        assert!(
            clock >= still.clock.clock && clock - still.clock.clock < 10_000_000,
            "KVM's clock goes on from the hold: {} then {clock} ns",
            still.clock.clock
        );
        for ((vcpu, held), deadline) in vcpus.iter().zip(&still.processors).zip(&deadlines) {
            let now = msr(vcpu, TSC);
            assert!(
                now >= held.tsc && now - held.tsc < khz * 10,
                "each TSC goes on from where it was held: {} then {now}",
                held.tsc
            );
            assert_eq!(
                msr(vcpu, TSC_DEADLINE),
                *deadline,
                "each deadline is set back"
            );
        }
        drop(super::still(&vm, &held).expect("the clocks read again, as a save reads them"));
    }

    /// On KVM: a machine held and set back with its helper kept out of the
    /// hold and set as processor 0 after it (a pause and a resume; a save
    /// while held) keeps the clock KVM gives it (kvm-clock's masterclock).
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_helper_set_after_a_set_back_keeps_the_machine_s_clock() {
        let kvm = Kvm::new().expect("KVM");
        let (vm, vcpus, helper) = helped(&kvm);
        // KVM works its masterclock out again when its clock is set.
        let stable = |vm: &VmFd| {
            let mut clock = vm.get_clock().expect("the clock reads");
            clock.flags = 0;
            vm.set_clock(&clock).expect("the clock is set");
            vm.get_clock().expect("the clock reads").flags & kvm_bindings::KVM_CLOCK_TSC_STABLE != 0
        };
        if !stable(&vm) {
            crate::lacking::lacks(
                "this host's KVM keeps no masterclock for any machine (its own clocksource is not the TSC): nothing to compare",
            );
            return;
        }
        let held: Vec<&VcpuFd> = vcpus.iter().collect();
        // A pause and a resume.
        let still = still(&vm, &held).expect("read");
        std::thread::sleep(std::time::Duration::from_millis(50));
        crate::vm::set_back(&vm, &held, Some(&helper), &still).expect("set back");
        assert!(
            stable(&vm),
            "after a resume, the helper set after the processors"
        );
        // A save while held: set back, then read again.
        let still = super::still(&vm, &held).expect("read");
        std::thread::sleep(std::time::Duration::from_millis(50));
        crate::vm::set_back(&vm, &held, Some(&helper), &still).expect("set back");
        drop(super::still(&vm, &held).expect("read again"));
        assert!(
            stable(&vm),
            "after a save while held, the helper set after the processors"
        );
        // And one left out of the set-back: what the helper is set for.
        let still = super::still(&vm, &held).expect("read");
        std::thread::sleep(std::time::Duration::from_millis(50));
        crate::vm::set_back(&vm, &held, None, &still).expect("set back");
        assert!(
            !stable(&vm),
            "a helper left as it was turns the machine's clock off"
        );
    }

    /// Runs each of `vcpus` once, to an `out`: what KVM asks of a processor
    /// (a masterclock update among it) is done as it enters the guest.
    fn entered(vm: &VmFd, vcpus: &mut [VcpuFd]) -> vm_memory::GuestMemoryMmap {
        let memory =
            vm_memory::GuestMemoryMmap::<()>::from_ranges(&[(vm_memory::GuestAddress(0), 0x10000)])
                .expect("memory");
        crate::vm::memory::register(vm, &memory).expect("its slots");
        // mov al, 0x5a; out 0x80, al
        vm_memory::Bytes::write_slice(
            &memory,
            &[0xb0, 0x5a, 0xe6, 0x80],
            vm_memory::GuestAddress(0x1000),
        )
        .expect("the code");
        for vcpu in vcpus.iter_mut() {
            run_once(vcpu);
        }
        memory
    }

    fn run_once(vcpu: &mut VcpuFd) {
        // An application processor waits for its start-up IPI otherwise.
        vcpu.set_mp_state(kvm_bindings::kvm_mp_state {
            mp_state: kvm_bindings::KVM_MP_STATE_RUNNABLE,
        })
        .expect("runnable");
        let mut sregs = vcpu.get_sregs().expect("its special registers");
        sregs.cs.base = 0;
        sregs.cs.selector = 0;
        vcpu.set_sregs(&sregs).expect("set");
        let mut regs = vcpu.get_regs().expect("its registers");
        regs.rip = 0x1000;
        regs.rflags = 2;
        vcpu.set_regs(&regs).expect("set");
        match vcpu.run().expect("it runs") {
            kvm_ioctls::VcpuExit::IoOut(0x80, _) => {}
            other => panic!("the processor did not come to its out: {other:?}"),
        }
    }

    /// The masterclock as a guest has it once its processors run again: the
    /// flag KVM gives, read with no set of the clock of the test's own.
    fn stable_as_run(vm: &VmFd, vcpus: &mut [VcpuFd]) -> bool {
        for vcpu in vcpus.iter_mut() {
            run_once(vcpu);
        }
        vm.get_clock().expect("the clock reads").flags & kvm_bindings::KVM_CLOCK_TSC_STABLE != 0
    }

    /// Holds `vcpus` and sets them back after 50 ms, as a pause and a resume
    /// do; `saved` reads them again between, as a save while held does.
    fn held_and_set_back(vm: &VmFd, vcpus: &[VcpuFd], helper: &VcpuFd, saved: bool) {
        let held: Vec<&VcpuFd> = vcpus.iter().collect();
        let mut still = still(vm, &held).expect("read");
        if saved {
            std::thread::sleep(std::time::Duration::from_millis(50));
            crate::vm::set_back(vm, &held, Some(helper), &still).expect("set back");
            still = super::still(vm, &held).expect("read again, as a save does");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        crate::vm::set_back(vm, &held, Some(helper), &still).expect("set back");
    }

    /// On KVM, as a guest has it: a machine with a refill's helper keeps the
    /// clock KVM gives it (kvm-clock's masterclock) once its processors run
    /// again after a start, a resume, and a save while held then a resume.
    /// No set of the clock of the test's own: KVM works the masterclock out
    /// again only at a set of the clock or as the processor that asked for it
    /// enters the guest, and the helper, which never runs, never does.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_machine_with_a_helper_runs_on_with_its_clock_stable() {
        let kvm = Kvm::new().expect("KVM");
        // A machine without a helper says whether this host's KVM keeps a
        // masterclock at all.
        let plain = kvm.create_vm().expect("a VM");
        super::super::create(&plain, crate::fitting::InterruptController::GicV3, 2)
            .expect("its interrupt controllers");
        let mut plain_vcpus: Vec<VcpuFd> = (0..2u8)
            .map(|id| {
                let vcpu = plain.create_vcpu(u64::from(id)).expect("a processor");
                vcpu.set_cpuid2(&cpu::cpuid(&kvm, u32::from(id), 2).expect("this host's CPUID"))
                    .expect("KVM takes it");
                cpu::msrs(&vcpu).expect("its MSRs");
                vcpu
            })
            .collect();
        let _plain_memory = entered(&plain, &mut plain_vcpus);
        let (vm, mut vcpus, helper) = helped(&kvm);
        let _memory = entered(&vm, &mut vcpus);
        if !stable_as_run(&plain, &mut plain_vcpus) {
            crate::lacking::lacks(
                "this host's KVM keeps no masterclock for any machine (its own clocksource is not the TSC): nothing to compare",
            );
            return;
        }
        assert!(stable_as_run(&vm, &mut vcpus), "after a start");
        held_and_set_back(&vm, &vcpus, &helper, false);
        assert!(stable_as_run(&vm, &mut vcpus), "after a resume");
        held_and_set_back(&vm, &vcpus, &helper, true);
        assert!(
            stable_as_run(&vm, &mut vcpus),
            "after a save while held, then a resume"
        );

        // A restore, as `Built::restore` then `finish` do it: the processors
        // from the state (counting far from this host's TSC), the clock from
        // the state, and only then the helper set as processor 0.
        let host = Host::new(&kvm).expect("the host");
        let saved: Vec<saved::Processor> = vcpus
            .iter()
            .map(|vcpu| {
                let mut saved = save_processor(vcpu, &host).expect("saved");
                for msr in &mut saved.msrs {
                    if msr.index == TSC {
                        msr.data = 9_000_000_000_000_000;
                    }
                }
                saved
            })
            .collect();
        let clock = vm.get_clock().expect("the clock reads");
        let restoring = kvm.create_vm().expect("a VM");
        super::super::create(&restoring, crate::fitting::InterruptController::GicV3, 2)
            .expect("its interrupt controllers");
        let mut restored: Vec<VcpuFd> = (0..2u8)
            .map(|id| restoring.create_vcpu(u64::from(id)).expect("a processor"))
            .collect();
        let restored_helper = restoring.create_vcpu(2).expect("the helper");
        for (vcpu, saved) in restored.iter().zip(&saved) {
            restore_processor(vcpu, saved, &host).expect("restored");
        }
        restoring
            .set_clock(&kvm_clock_data {
                clock: clock.clock,
                ..Default::default()
            })
            .expect("the clock from the state");
        assert!(
            crate::vm::helper_follows(&restoring, &restored_helper, &restored[0]),
            "set as processor 0, as `finish` sets it"
        );
        let _restored_memory = entered(&restoring, &mut restored);
        assert!(
            stable_as_run(&restoring, &mut restored),
            "after a restore, the helper set after the clock"
        );

        // A restore into a VM whose masterclock is off before the restore's
        // writes (its processors counted apart): the restore puts them in
        // step, `finish` sets the helper as processor 0, and the clock is
        // stable as the machine runs.
        let off = kvm.create_vm().expect("a VM");
        super::super::create(&off, crate::fitting::InterruptController::GicV3, 2)
            .expect("its interrupt controllers");
        // Their CPUID as the state's: KVM takes no other once they have run.
        let mut off_vcpus: Vec<VcpuFd> = (0..2u8)
            .map(|id| {
                let vcpu = off.create_vcpu(u64::from(id)).expect("a processor");
                vcpu.set_cpuid2(&cpu::cpuid(&kvm, u32::from(id), 2).expect("this host's CPUID"))
                    .expect("KVM takes it");
                vcpu
            })
            .collect();
        let off_helper = off.create_vcpu(2).expect("the helper");
        let _off_memory = entered(&off, &mut off_vcpus);
        let apart = Msrs::from_entries(&[kvm_msr_entry {
            index: TSC,
            data: 1 << 40,
            ..Default::default()
        }])
        .expect("one MSR");
        assert_eq!(off_vcpus[1].set_msrs(&apart).expect("written"), 1);
        assert!(
            !stable_as_run(&off, &mut off_vcpus),
            "the VM's clock is off before the restore"
        );
        for (vcpu, saved) in off_vcpus.iter().zip(&saved) {
            restore_processor(vcpu, saved, &host).expect("restored");
        }
        off.set_clock(&kvm_clock_data {
            clock: clock.clock,
            ..Default::default()
        })
        .expect("the clock from the state");
        assert!(
            crate::vm::helper_follows(&off, &off_helper, &off_vcpus[0]),
            "set as processor 0, as `finish` sets it"
        );
        assert!(
            stable_as_run(&off, &mut off_vcpus),
            "after a restore into a VM whose clock was off before it"
        );

        // A machine restored whose helper was not set at its start (`follow`
        // failed: it runs without its refill, and its clock is off, the
        // helper counting apart): at a set-back the helper takes processor
        // 0's TSC, and the clock is stable again as the machine runs, though
        // KVM asks that of the processor whose write matched them all.
        let unset = kvm.create_vm().expect("a VM");
        super::super::create(&unset, crate::fitting::InterruptController::GicV3, 2)
            .expect("its interrupt controllers");
        let mut unset_vcpus: Vec<VcpuFd> = (0..2u8)
            .map(|id| unset.create_vcpu(u64::from(id)).expect("a processor"))
            .collect();
        let unset_helper = unset.create_vcpu(2).expect("the helper");
        for (vcpu, saved) in unset_vcpus.iter().zip(&saved) {
            restore_processor(vcpu, saved, &host).expect("restored");
        }
        unset
            .set_clock(&kvm_clock_data {
                clock: clock.clock,
                ..Default::default()
            })
            .expect("the clock from the state");
        let _unset_memory = entered(&unset, &mut unset_vcpus);
        assert!(
            !stable_as_run(&unset, &mut unset_vcpus),
            "a helper not set at a restore leaves the clock off"
        );
        held_and_set_back(&unset, &unset_vcpus, &unset_helper, false);
        assert!(
            stable_as_run(&unset, &mut unset_vcpus),
            "after a resume of a machine whose helper was not set at its start"
        );

        // And what it is for: a helper left as it was at a set-back turns
        // the clock off, as the guest has it.
        let held: Vec<&VcpuFd> = vcpus.iter().collect();
        let still = super::still(&vm, &held).expect("read");
        std::thread::sleep(std::time::Duration::from_millis(50));
        crate::vm::set_back(&vm, &held, None, &still).expect("set back");
        drop(held);
        assert!(
            !stable_as_run(&vm, &mut vcpus),
            "a helper left out of the set-back turns the machine's clock off"
        );
    }

    /// On a real vcpu: a machine saved with one processor present, on a set
    /// older than this host's and at another clock rate, is restored with a
    /// room of two; processor 1, which the state does not hold, is given
    /// processor 0's set and rate, and its own place.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_a_processor_the_state_does_not_hold_is_given_processor_0_s_set_and_rate() {
        let kvm = Kvm::new().expect("KVM");
        let made = || {
            let vm = kvm.create_vm().expect("a VM");
            super::super::create(&vm, crate::fitting::InterruptController::GicV3, 1)
                .expect("its interrupt controllers");
            vm
        };
        let leaf = |cpuid: &CpuId, function: u32| {
            cpuid
                .as_slice()
                .iter()
                .find(|entry| entry.function == function && entry.index == 0)
                .copied()
                .unwrap_or_else(|| panic!("leaf {function:#x} is there"))
        };

        let saving = made();
        let first = saving.create_vcpu(0).expect("processor 0");
        let mut older = cpu::cpuid(&kvm, 0, 2).expect("this host's CPUID, for a room of two");
        let dropped = {
            let used = cpu::FEATURES
                .iter()
                .find(|feature| feature.function == 7 && feature.index == 0)
                .and_then(|feature| {
                    feature
                        .registers
                        .iter()
                        .find(|(register, _)| *register == cpu::Register::Ebx)
                })
                .map(|(_, mask)| *mask)
                .expect("leaf 7 is a feature leaf");
            let entry = older
                .as_mut_slice()
                .iter_mut()
                .find(|entry| entry.function == 7 && entry.index == 0)
                .expect("leaf 7");
            let given = entry.ebx & used;
            assert_ne!(given, 0, "this host shows something of leaf 7 Ebx");
            let bit = given.isolate_lowest_one();
            entry.ebx &= !bit;
            bit
        };
        first.set_cpuid2(&older).expect("KVM takes the older set");
        cpu::msrs(&first).expect("its MSRs");
        let here_khz = first.get_tsc_khz().expect("this host's rate");
        let scales =
            kvm.check_extension(Cap::TscControl) && first.set_tsc_khz(here_khz / 10 * 9).is_ok();
        let host = Host::new(&kvm).expect("the host");
        let saved = save_processor(&first, &host).expect("processor 0 is saved");

        let restoring = made();
        let zero = restoring.create_vcpu(0).expect("processor 0");
        let one = restoring.create_vcpu(1).expect("processor 1");
        restore_processor(&zero, &saved, &host).expect("processor 0 is restored");
        processor_as(&one, &saved, 1, 2).expect("KVM takes processor 0's set for processor 1");

        let given = one
            .get_cpuid2(KVM_MAX_CPUID_ENTRIES)
            .expect("processor 1's CPUID reads back");
        let kept =
            CpuId::from_entries(&entries(&saved).expect("its CPUID reads")).expect("a CPUID fits");
        assert_eq!(
            leaf(&given, 7),
            leaf(&kept, 7),
            "processor 1 shows leaf 7 as processor 0 was saved with it"
        );
        assert_eq!(leaf(&given, 7).ebx & dropped, 0, "not this host's leaf 7");
        let here = shown_here(&kvm, 2).expect("this host's set");
        let older = shown_saved([&saved]).expect("its CPUID reads");
        assert!(
            older.lacks(&here).is_empty() && !here.lacks(&older).is_empty(),
            "the saved set has fewer bits than this host's: {older} against {here}"
        );
        assert_eq!(
            Shown::of_machine(given.as_slice()),
            older,
            "processor 1 keeps the older set"
        );
        let (one_leaf, kept_leaf) = (leaf(&given, 1), leaf(&kept, 1));
        assert_eq!(
            (
                one_leaf.eax,
                one_leaf.ecx,
                one_leaf.edx,
                one_leaf.ebx & 0x00ff_ffff
            ),
            (
                kept_leaf.eax,
                kept_leaf.ecx,
                kept_leaf.edx,
                kept_leaf.ebx & 0x00ff_ffff
            ),
            "processor 1 shows leaf 1 as processor 0 was saved with it"
        );
        assert_eq!(one_leaf.ebx >> 24, 1, "its APIC id is its own");
        assert_eq!(leaf(&given, 0xb).edx, 1, "its topology id is its own");
        assert_eq!(
            Shown::of_machine(given.as_slice()),
            shown_saved([&saved]).expect("its CPUID reads")
        );
        assert_ne!(
            Shown::of_machine(given.as_slice()),
            shown_here(&kvm, 2).expect("this host's set"),
            "it is not this host's set"
        );

        if scales {
            assert_eq!(
                one.get_tsc_khz().expect("its rate reads"),
                saved.tsc_khz,
                "processor 1 counts at processor 0's saved rate"
            );
            assert_ne!(saved.tsc_khz, here_khz, "not this host's rate");
        } else {
            eprintln!(
                "this host cannot scale the TSC from {here_khz} kHz: the rate given to processor 1 is not checked here"
            );
        }
    }

    #[test]
    fn a_machine_is_shown_what_any_of_its_saved_processors_shows_it() {
        let processor = |ecx| saved::Processor {
            cpuid: vec![bytes(&entry(1, ecx, 0))],
            ..Default::default()
        };
        let (first, second) = (processor(0b0010), processor(0b1000));
        let shown = shown_saved([&first, &second]).expect("their CPUIDs read");
        assert_eq!(shown, Shown::of_machine(&[entry(1, 0b1010, 0)]));
        let host = CpuId::from_entries(&[entry(1, 0b0010, 0)]).expect("a CPUID fits");
        assert!(
            !shown.lacks(&Shown::of_host(&host)).is_empty(),
            "a host that lacks what only the second processor shows is found lacking early, as its restore would find it"
        );
    }

    #[test]
    fn what_the_vmm_or_the_guest_sets_itself_is_not_asked_of_the_host() {
        let host = CpuId::from_entries(&[entry(1, 0, 0)]).expect("a CPUID fits");
        let ours = (1 << 31) | (1 << 24) | (1 << 27);
        assert!(check_features(&[entry(1, ours, (1 << 28) | (1 << 9))], &host).is_ok());
    }

    #[test]
    fn a_saved_structure_of_the_wrong_size_is_refused() {
        let wrong = read::<kvm_clock_data>(&[0; 12], "clock").expect_err("12 bytes are no clock");
        assert!(wrong.to_string().contains("48"), "{wrong}");
    }

    /// An MSR another host's KVM lists and this one's does not: Intel's
    /// feature control, AMD's TSC ratio, AMD's host save area.
    fn an_msr_this_host_lacks(host: &Host) -> u32 {
        [0x3a, TSC_RATIO, 0xc001_0117]
            .into_iter()
            .find(|msr| !host.msrs.contains(msr))
            .expect("this host's KVM lists none of Intel's and AMD's own")
    }

    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_an_msr_this_host_lacks_is_left_out_at_its_reset_value_and_refuses_at_any_other() {
        let kvm = Kvm::new().expect("KVM");
        let host = Host::new(&kvm).expect("the host");
        let lacked = an_msr_this_host_lacks(&host);
        let made = || {
            let vm = kvm.create_vm().expect("a VM");
            super::super::create(&vm, crate::fitting::InterruptController::GicV3, 1)
                .expect("its interrupt controllers");
            vm
        };
        let saving = made();
        let first = saving.create_vcpu(0).expect("processor 0");
        first
            .set_cpuid2(&cpu::cpuid(&kvm, 0, 1).expect("this host's CPUID"))
            .expect("KVM takes it");
        let saved = save_processor(&first, &host).expect("processor 0 is saved");
        let with = |data: u64| {
            let mut saved = saved.clone();
            saved.msrs.push(saved::Msr {
                index: lacked,
                data,
            });
            saved
        };
        let restoring = made();
        let zero = restoring.create_vcpu(0).expect("processor 0");
        restore_processor(&zero, &with(reset_value(lacked)), &host)
            .expect("an MSR this host lacks, at its reset value, is left out");
        let restoring = made();
        let zero = restoring.create_vcpu(0).expect("processor 0");
        let refused = restore_processor(&zero, &with(reset_value(lacked) ^ 5), &host)
            .expect_err("one that holds anything else refuses the restore");
        assert_eq!(
            refused.to_string(),
            format!("this host does not take the machine's MSR {lacked:#x}")
        );
    }

    /// Whether MSR `index` is one a processor KVM makes anew holds a value of
    /// its host's in: what another host's new processor holds is not known,
    /// so a state leaves them out only at 0.
    fn the_host_s(index: u32) -> bool {
        VMX_CAPABILITIES.contains(&index)
            || matches!(
                index,
                TSC
                | 0x8b // the microcode's revision
                | 0x10a // the processor's capabilities
                | 0xce // the platform's information
                | 0x1a0 // the processor's enabled features
                | 0x345 // Intel's counters' capabilities
                | 0x38f // Intel's counters, enabled
                | 0xc000_0301 // AMD's counters, enabled
                | 0x4000_0010 // Hyper-V's: the TSC's frequency
                | 0x4000_0020 // Hyper-V's: the reference TSC's frequency
                | 0x4000_0022 // Hyper-V's: the frequencies, again
                | 0x4000_0023 // Hyper-V's: the APIC's frequency
            )
    }

    /// Intel's VMX capabilities, which a host with nested VMX lists, each its
    /// host's: BASIC to VMFUNC, and the tertiary and secondary exit controls a
    /// newer one lists beside them.
    const VMX_CAPABILITIES: std::ops::RangeInclusive<u32> = 0x480..=0x493;

    /// What a new processor held on an Intel host with nested VMX (a Xeon
    /// Platinum 8124M) that the table of reset values did not know: each
    /// is its host's.
    #[test]
    fn what_a_new_processor_of_an_intel_host_with_nested_vmx_holds_is_its_host_s() {
        let held: [(u32, u64); 13] = [
            (0x345, 0x2005),
            (0x480, 0xd8_1000_011e_57ed),
            (0x48d, 0xff_0000_0016),
            (0x48e, 0xfff9_fffe_0400_6172),
            (0x48f, 0xff_ffff_0003_6dfb),
            (0x490, 0x1_f3ff_0000_11fb),
            (0x485, 0x2000_0165),
            (0x486, 0x8000_0021),
            (0x488, 0x2000),
            (0x48a, 0x32),
            (0x48b, 0x213_7bff_0000_0000),
            (0x48c, 0xf01_0633_4041),
            (0x491, 0x1),
        ];
        let unlike: Vec<String> = held
            .iter()
            .filter(|(index, data)| *data != reset_value(*index) && !the_host_s(*index))
            .map(|(index, data)| format!("{index:#x} holds {data:#x}"))
            .collect();
        assert!(
            unlike.is_empty(),
            "not as the table says: {}",
            unlike.join(", ")
        );
    }

    /// The host's processor, as its kernel names it, for a failure to say.
    fn processor() -> String {
        std::fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|info| {
                info.lines()
                    .find_map(|line| line.strip_prefix("model name"))
                    .map(|name| name.trim_start_matches([' ', '\t', ':']).to_owned())
            })
            .unwrap_or_else(|| String::from("a processor that does not say its name"))
    }

    /// Keeps the table of reset values honest: every MSR a processor KVM
    /// makes anew here holds what the table says, or is one whose value is
    /// its host's. An MSR a newer KVM lists, at another value, fails here
    /// until it is put in one or the other.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn on_kvm_every_msr_of_a_new_processor_holds_its_reset_value_or_its_host_s() {
        let kvm = Kvm::new().expect("KVM");
        let host = Host::new(&kvm).expect("the host");
        let vm = kvm.create_vm().expect("a VM");
        super::super::create(&vm, crate::fitting::InterruptController::GicV3, 1)
            .expect("its interrupt controllers");
        let vcpu = vm.create_vcpu(0).expect("processor 0");
        vcpu.set_cpuid2(&cpu::cpuid(&kvm, 0, 1).expect("this host's CPUID"))
            .expect("KVM takes it");
        let unlike: Vec<String> = read_msrs(&vcpu, &host.msrs)
            .expect("its MSRs read")
            .into_iter()
            .filter(|msr| msr.data != reset_value(msr.index) && !the_host_s(msr.index))
            .map(|msr| format!("{:#x} holds {:#x}", msr.index, msr.data))
            .collect();
        assert!(
            unlike.is_empty(),
            "not as the table says, on {}: {}",
            processor(),
            unlike.join(", ")
        );
    }

    #[test]
    fn an_msr_s_reset_value_is_0_but_for_those_a_new_processor_sets() {
        assert_eq!(reset_value(0x3a), 0);
        assert_eq!(reset_value(0x48), 0);
        assert_eq!(reset_value(TSC_RATIO), 1 << 32);
        assert_eq!(reset_value(PAT), 0x0007_0406_0007_0406);
        // The host's own, on a new processor: 0 stands for them, so that a
        // state holding a host's values there is refused where they are not.
        for host_s in [0x345, 0x480, 0x48c, 0x491, 0x493] {
            assert_eq!(reset_value(host_s), 0, "{host_s:#x}");
        }
    }

    #[test]
    #[ignore = "reads this host's processor: needs KVM"]
    fn every_msr_a_machine_carries_here_is_one_this_host_s_kvm_takes() {
        let carried = msrs_carried();
        let here = msrs_here().unwrap();
        println!("{} MSRs carried of {} listed", carried.len(), here.len());
        assert!(!carried.is_empty());
        assert!(carried.iter().all(|msr| here.contains(msr)));
    }
}
