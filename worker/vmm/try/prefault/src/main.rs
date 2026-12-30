//! What a machine's first touch of its memory costs once KVM's mappings of it
//! are gone, as a capture's write-protect takes them, with and without a
//! refill by processors the machine never runs (KVM_PRE_FAULT_MEMORY, as
//! `virtax-vmm`'s refill does it); and whether such a processor, set as the
//! machine's are, leaves KVM's masterclock on.
//!
//! cargo build --release -p virtax-vmm-try-prefault, then, as root on the
//! worker: target/release/virtax-vmm-try-prefault [GIB] (the refill, 1 GiB by
//! default) or target/release/virtax-vmm-try-prefault clocks.

/// The trial's machine is x86-64's: its code, flat 32-bit, and its MSRs.
#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};

    use kvm_bindings::{Msrs, kvm_msr_entry, kvm_segment, kvm_userspace_memory_region};
    use kvm_ioctls::{Kvm, VcpuExit, VcpuFd, VmFd};

    pub const GIB: u64 = 1 << 30;
    const PAGE: u64 = 4096;
    const CODE: u64 = 0x1000;
    const DATA: u64 = 0x20_0000;
    const KVMIO: libc::c_ulong = 0xAE;
    const CHECK_EXTENSION: libc::c_ulong = KVMIO << 8 | 0x03;
    const CAP_PRE_FAULT_MEMORY: libc::c_ulong = 236;
    const PRE_FAULT_MEMORY: libc::c_ulong =
        3 << 30 | (std::mem::size_of::<PreFault>() as libc::c_ulong) << 16 | KVMIO << 8 | 0xd5;
    const SET_DEVICE_ATTR: libc::c_ulong = 0x4018_aee1;
    const GET_DEVICE_ATTR: libc::c_ulong = 0x4018_aee2;
    const TSC: u32 = 0x10;

    #[repr(C)]
    #[derive(Default)]
    struct PreFault {
        gpa: u64,
        size: u64,
        flags: u64,
        padding: [u64; 5],
    }

    fn pre_fault(vcpu: &VcpuFd, gpa: u64, size: u64) -> Vec<i32> {
        let mut range = PreFault {
            gpa,
            size,
            ..PreFault::default()
        };
        let mut errors = Vec::new();
        while range.size > 0 {
            // SAFETY: a vcpu's fd and a struct of the ioctl's layout, which outlives the call.
            let done = unsafe { libc::ioctl(vcpu.as_raw_fd(), PRE_FAULT_MEMORY, &raw mut range) };
            if done < 0 {
                let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
                if errno == libc::EAGAIN || errno == libc::EINTR {
                    continue;
                }
                errors.push(errno);
                break;
            }
        }
        errors
    }

    fn flat(selector: u16, kind: u8) -> kvm_segment {
        kvm_segment {
            base: 0,
            limit: 0xffff_ffff,
            selector,
            type_: kind,
            present: 1,
            dpl: 0,
            db: 1,
            s: 1,
            l: 0,
            g: 1,
            avl: 0,
            unusable: 0,
            padding: 0,
        }
    }

    /// One pass of the machine over [DATA, DATA + size), a read or a write a
    /// page: how long it took.
    fn pass(vcpu: &mut VcpuFd, size: u64) -> Duration {
        let mut regs = vcpu.get_regs().expect("its registers");
        regs.rip = CODE;
        regs.rsi = DATA;
        regs.rdi = DATA + size;
        regs.rflags = 2;
        vcpu.set_regs(&regs).expect("its registers set");
        let started = Instant::now();
        match vcpu.run().expect("the machine runs") {
            VcpuExit::IoOut(0x80, _) => started.elapsed(),
            other => panic!("the machine left as {other:?}"),
        }
    }

    fn code(memory: *mut u8, write: bool) {
        // loop: mov eax,[esi] (or mov [esi],eax); add esi,0x1000; cmp esi,edi; jb loop; out 0x80,al
        let access: [u8; 2] = if write { [0x89, 0x06] } else { [0x8b, 0x06] };
        let bytes = [
            access[0], access[1], 0x81, 0xc6, 0x00, 0x10, 0x00, 0x00, 0x39, 0xfe, 0x72, 0xf4, 0xe6,
            0x80,
        ];
        // SAFETY: CODE lies inside the mapping, which outlives the machine.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                memory.add(usize::try_from(CODE).expect("small")),
                bytes.len(),
            );
        }
    }

    /// Takes KVM's mappings of the data away as a write-protect does.
    fn out_of_sight(memory: *mut u8, size: u64) {
        let size = usize::try_from(size).expect("a size of this host");
        // SAFETY: the range lies inside the mapping.
        unsafe {
            let at = memory.add(usize::try_from(DATA).expect("small")).cast();
            assert_eq!(libc::mprotect(at, size, libc::PROT_READ), 0);
            assert_eq!(
                libc::mprotect(at, size, libc::PROT_READ | libc::PROT_WRITE),
                0
            );
        }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "pages and microseconds are far below 2^53"
    )]
    fn per_page(took: Duration, size: u64) -> f64 {
        took.as_secs_f64() * 1e6 / (size / PAGE) as f64
    }

    fn refill(vcpus: &[VcpuFd], size: u64) -> (Duration, Vec<i32>) {
        let started = Instant::now();
        let count = u64::try_from(vcpus.len()).expect("a few");
        let slice = (size / count).div_ceil(PAGE) * PAGE;
        let errors = std::thread::scope(|scope| {
            let running: Vec<_> = vcpus
                .iter()
                .zip(0u64..)
                .map(|(vcpu, n)| {
                    let gpa = DATA + n * slice;
                    let len = slice.min(DATA + size - gpa);
                    scope.spawn(move || pre_fault(vcpu, gpa, len))
                })
                .collect();
            running
                .into_iter()
                .flat_map(|thread| thread.join().expect("a refill thread"))
                .collect()
        });
        (started.elapsed(), errors)
    }

    fn possible(vm: &VmFd) -> i32 {
        // SAFETY: KVM_CHECK_EXTENSION takes a plain number.
        unsafe { libc::ioctl(vm.as_raw_fd(), CHECK_EXTENSION, CAP_PRE_FAULT_MEMORY) }
    }

    pub fn trial(size: u64) {
        let kvm = Kvm::new().expect("KVM");
        let vm = kvm.create_vm().expect("a VM");
        println!(
            "trial: KVM_CAP_PRE_FAULT_MEMORY = {} on {}",
            possible(&vm),
            std::fs::read_to_string("/proc/sys/kernel/osrelease")
                .unwrap_or_default()
                .trim()
        );
        let total = usize::try_from(DATA + size).expect("a size of this host");
        // SAFETY: memfd_create with a nul-terminated name.
        let fd = unsafe { libc::memfd_create(c"virtax-try-prefault".as_ptr(), 0) };
        assert!(fd >= 0, "a memfd");
        // SAFETY: the fd is ours, and ftruncate takes a plain size.
        let sized = unsafe { libc::ftruncate(fd, i64::try_from(total).expect("small")) };
        assert_eq!(sized, 0, "the memfd is sized");
        // SAFETY: a shared mapping of the memfd, as the vmm maps a machine's memory.
        let memory = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                total,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd,
                0,
            )
        }
        .cast::<u8>();
        assert_ne!(memory.cast(), libc::MAP_FAILED, "the memory is mapped");
        let region = kvm_userspace_memory_region {
            slot: 0,
            flags: 0,
            guest_phys_addr: 0,
            memory_size: DATA + size,
            userspace_addr: memory as u64,
        };
        // SAFETY: the region is a live mapping that outlives the VM.
        unsafe { vm.set_user_memory_region(region) }.expect("its memory");
        // The host has every page, as it has after a capture.
        // SAFETY: inside the mapping.
        unsafe {
            std::ptr::write_bytes(
                memory.add(usize::try_from(DATA).expect("small")),
                1,
                usize::try_from(size).expect("small"),
            );
        }
        let mut runner = vm.create_vcpu(0).expect("its processor");
        let mut sregs = runner.get_sregs().expect("its special registers");
        sregs.cs = flat(0x8, 0xb);
        sregs.ds = flat(0x10, 0x3);
        sregs.es = sregs.ds;
        sregs.ss = sregs.ds;
        sregs.cr0 |= 1;
        runner.set_sregs(&sregs).expect("flat mode");
        let helpers: Vec<VcpuFd> = (1..=4)
            .map(|id| vm.create_vcpu(id).expect("a helper"))
            .collect();
        for write in [false, true] {
            let what = if write { "write" } else { "read" };
            code(memory, write);
            let first = pass(&mut runner, size);
            let warm = pass(&mut runner, size);
            println!(
                "trial: {what}: first pass {:.2} us a page, warm {:.3} us a page",
                per_page(first, size),
                per_page(warm, size)
            );
            for _ in 0..3 {
                out_of_sight(memory, size);
                let cold = pass(&mut runner, size);
                println!(
                    "trial: {what}: out of sight, no refill: {:.2} us a page ({cold:.2?})",
                    per_page(cold, size)
                );
                for threads in [1usize, 2, 4] {
                    out_of_sight(memory, size);
                    let (took, errors) = refill(&helpers[..threads], size);
                    let after = pass(&mut runner, size);
                    println!(
                        "trial: {what}: out of sight, refilled by {threads} never-run processor(s) in {took:.2?} (errors {errors:?}): {:.3} us a page ({after:.2?})",
                        per_page(after, size)
                    );
                }
            }
        }
    }

    fn offset(vcpu: &VcpuFd, request: libc::c_ulong, value: &mut u64) {
        let attr = kvm_bindings::kvm_device_attr {
            flags: 0,
            group: kvm_bindings::KVM_VCPU_TSC_CTRL,
            attr: u64::from(kvm_bindings::KVM_VCPU_TSC_OFFSET),
            addr: std::ptr::from_mut(value) as u64,
        };
        // SAFETY: the attribute names a u64 that outlives the call.
        let done = unsafe { libc::ioctl(vcpu.as_raw_fd(), request, &raw const attr) };
        assert_eq!(done, 0, "{}", std::io::Error::last_os_error());
    }

    fn stable(vm: &VmFd) -> bool {
        let mut clock = vm.get_clock().expect("the clock reads");
        clock.flags = 0;
        vm.set_clock(&clock).expect("the clock is set");
        vm.get_clock().expect("the clock reads").flags & kvm_bindings::KVM_CLOCK_TSC_STABLE != 0
    }

    /// KVM's masterclock (KVM_CLOCK_TSC_STABLE) after the TSC writes a resume
    /// and a restore make, with a never-run processor among them or not.
    pub fn clocks() {
        let kvm = Kvm::new().expect("KVM");
        println!(
            "clocks: the host's clocksource is {}",
            std::fs::read_to_string(
                "/sys/devices/system/clocksource/clocksource0/current_clocksource"
            )
            .unwrap_or_default()
            .trim()
        );
        for (case, helper, among) in [
            ("no helper", false, false),
            ("a helper made, nothing more", true, false),
            ("a resume's offsets, the helper left out", true, false),
            ("a resume's offsets, the helper among them", true, true),
            ("a restore's TSC, the helper left out", true, false),
            ("a restore's TSC, the helper among them", true, true),
        ] {
            let vm = kvm.create_vm().expect("a VM");
            let vcpus: Vec<VcpuFd> = (0..2)
                .map(|id| vm.create_vcpu(id).expect("a processor"))
                .collect();
            let extra = helper.then(|| vm.create_vcpu(8).expect("the helper"));
            let mut all: Vec<&VcpuFd> = vcpus.iter().collect();
            if among {
                all.extend(extra.iter());
            }
            if case.contains("resume") {
                let mut first = 0;
                offset(&vcpus[0], GET_DEVICE_ATTR, &mut first);
                for vcpu in &all {
                    let mut moved = first.wrapping_sub(123_456_789);
                    offset(vcpu, SET_DEVICE_ATTR, &mut moved);
                }
            }
            if case.contains("restore") {
                for vcpu in &all {
                    let msrs = Msrs::from_entries(&[kvm_msr_entry {
                        index: TSC,
                        data: 9_000_000_000_000_000,
                        ..Default::default()
                    }])
                    .expect("one MSR");
                    assert_eq!(vcpu.set_msrs(&msrs).expect("the TSC is written"), 1);
                }
            }
            println!(
                "clocks: {case}: the masterclock is {}",
                if stable(&vm) { "on" } else { "off" }
            );
        }
    }
}

#[cfg(target_arch = "x86_64")]
fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("clocks") => x86::clocks(),
        given => x86::trial(given.and_then(|gib| gib.parse::<u64>().ok()).unwrap_or(1) * x86::GIB),
    }
}

#[cfg(not(target_arch = "x86_64"))]
fn main() {
    eprintln!("this trial runs a machine of x86-64 code: it is for x86-64 workers alone");
    std::process::exit(2);
}
