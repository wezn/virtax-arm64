//! What a machine can read, put back in its processors' sight once its memory
//! was taken out of it: KVM's mappings of each page the host still has mapped
//! in the vmm, made again in the
//! background by a processor of its own that the machine is never told of
//! and that never runs (KVM_PRE_FAULT_MEMORY, Linux's api.rst 4.143), so that
//! the machine's first touch of each page costs it no fault in KVM. Only
//! while the machine runs: held before it is held, and ended with it.
//!
//! What the host has is read from /proc/self/pagemap for each slice just
//! before it is put back: a hole of the machine's memory, or a page put
//! away, is not faulted in, as of that read. A page put away between the
//! read and its call (one slice, at most 2 MiB, later) is faulted back by
//! the call as by any touch, which brings back a page the machine may not
//! be using.
//!
//! On a host that is itself a guest (the hypervisor bit of its own CPUID)
//! it puts nothing back after a capture: there a machine's first write to a
//! page put back costs a flush of its processors' TLBs that the host's own
//! hypervisor makes, several times the fault it would have taken otherwise,
//! and more than the reads gain (puts_back_after_a_save).
//!
//! So it puts back only after a capture of a machine that runs on, whose
//! pages stay mapped in the vmm while KVM's mappings of them go. After a
//! start from a point, a wake or an arrival the vmm's mapping of the
//! machine's memory is new, has no page in it until the machine touches one,
//! and nothing is put back: each page costs its first touch a fault, as
//! without a refill.

use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use kvm_ioctls::{VcpuFd, VmFd};
use vm_memory::{GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion};

const KVMIO: libc::c_ulong = 0xAE;
/// KVM_CHECK_EXTENSION, _IO(KVMIO, 0x03), asked of the VM.
const CHECK_EXTENSION: libc::c_ulong = KVMIO << 8 | 0x03;
const CAP_PRE_FAULT_MEMORY: libc::c_ulong = 236;
/// KVM_PRE_FAULT_MEMORY, _IOWR(KVMIO, 0xd5, struct kvm_pre_fault_memory).
const PRE_FAULT_MEMORY: libc::c_ulong =
    3 << 30 | (std::mem::size_of::<PreFault>() as libc::c_ulong) << 16 | KVMIO << 8 | 0xd5;
const PAGE: u64 = 4096;
/// How much is put back between two looks at whether the machine still runs.
const SLICE: u64 = 2 << 20;
/// The most one call puts back: what a hold may wait for, at worst, when its
/// kick comes between two calls.
const CALL: u64 = 512 << 10;
/// The longest a hold waits for the call under way to end once it is kicked.
const CUT_WITHIN: Duration = Duration::from_millis(100);
/// A page the host has mapped, as /proc/self/pagemap says it.
const PRESENT: u64 = 1 << 63;

#[repr(C)]
#[derive(Default)]
struct PreFault {
    gpa: u64,
    size: u64,
    flags: u64,
    padding: [u64; 5],
}

/// Whether this host's KVM can put a machine's memory back in sight, asked
/// of `vm`: where it cannot, nothing is put back, and the vmm says so once.
pub fn possible(vm: &VmFd) -> bool {
    static SAID: std::sync::Once = std::sync::Once::new();
    // SAFETY: KVM_CHECK_EXTENSION takes a plain number and reads nothing else.
    let answer = unsafe { libc::ioctl(vm.as_raw_fd(), CHECK_EXTENSION, CAP_PRE_FAULT_MEMORY) };
    let possible = answer > 0 && !UNSUPPORTED.load(Ordering::Relaxed) && ARCHITECTURE;
    if !possible {
        SAID.call_once(|| match ARCHITECTURE {
            true => tracing::info!(
                capability = answer,
                "this host's kernel cannot put a machine's memory back in its processors' sight (KVM_PRE_FAULT_MEMORY): after a capture, a start from a point, a wake or an arrival, each page costs its first touch a fault, as before"
            ),
            false => tracing::info!(
                capability = answer,
                "a machine's memory is not put back in its processors' sight on arm64 yet: after a capture, a start from a point, a wake or an arrival, each page costs its first touch a fault, as before"
            ),
        });
    }
    possible
}

/// The helper processor is made on x86-64 alone: on arm64 no kernel we run
/// has the call yet (it is in Linux after 7.3), and its processor would sit
/// in the interrupt controller the machine is shown, which is to be proven
/// on a kernel that has it before it is made there.
const ARCHITECTURE: bool = cfg!(target_arch = "x86_64");

/// Set once KVM says the call is not for this host after all (EOPNOTSUPP):
/// no machine after is given a helper.
static UNSUPPORTED: AtomicBool = AtomicBool::new(false);

#[derive(Default)]
struct State {
    /// The machine's processors run.
    runs: bool,
    /// Its memory was taken out of its processors' sight since it was last
    /// put back whole.
    due: bool,
    ending: bool,
    /// A call is under way, from the look that let it go until it ended.
    calling: bool,
    /// Moved on by every hold and every taking out of sight: a pass begun
    /// before it goes no further.
    epoch: u64,
    /// Pages put back, for what is told and for tests.
    filled: u64,
    /// Passes that put back all there was.
    passes: u64,
}

struct Shared {
    helper: Mutex<VcpuFd>,
    /// Set by a hold and an end before the kick: no call is begun after.
    cut: AtomicBool,
    state: Mutex<State>,
    changed: Condvar,
    thread: OnceLock<libc::pthread_t>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The machine's refill: its helper processor and the thread that drives it.
pub struct Refill {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl Refill {
    /// Drives `helper` over `memory`, the machine's regions: due at once
    /// when `due` (the machine comes from a state), let go when `runs`. A
    /// refill whose thread cannot be made puts nothing back, and keeps its
    /// helper for the machine's clocks ([`Refill::idle`]).
    pub fn start(helper: VcpuFd, memory: GuestMemoryMmap, due: bool, runs: bool) -> Self {
        super::vcpu::install();
        let shared = Self::shared(helper, due, runs);
        let driving = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name("virtax-refill".into())
            .spawn(move || drive(&driving, &memory));
        match thread {
            Ok(thread) => Self {
                shared,
                thread: Some(thread),
            },
            Err(error) => {
                tracing::warn!(%error, "this machine's memory is not put back in sight: the thread that would put it back cannot be made");
                Self {
                    shared,
                    thread: None,
                }
            }
        }
    }

    /// A refill that puts nothing back: its helper, which KVM counts among
    /// the machine's processors once made, kept for their clocks alone.
    pub fn idle(helper: VcpuFd) -> Self {
        Self {
            shared: Self::shared(helper, false, false),
            thread: None,
        }
    }

    fn shared(helper: VcpuFd, due: bool, runs: bool) -> Arc<Shared> {
        Arc::new(Shared {
            helper: Mutex::new(helper),
            cut: AtomicBool::new(false),
            state: Mutex::new(State {
                runs,
                due,
                ..State::default()
            }),
            changed: Condvar::new(),
            thread: OnceLock::new(),
        })
    }

    /// The machine's memory was taken out of its processors' sight: it is
    /// put back once the machine runs.
    pub fn due(&self) {
        let mut state = self.shared.state();
        state.due = true;
        state.epoch += 1;
        self.shared.changed.notify_all();
    }

    /// Nothing is put back until the refill is due again: a pass the hold
    /// cut (a start's, before its first capture) is not taken up after it.
    pub fn not_due(&self) {
        let mut state = self.shared.state();
        state.due = false;
        state.epoch += 1;
    }

    /// Holds the refill: returns once no call of it is under way, cutting
    /// the one under way short (it is kicked as a processor is). Nothing is
    /// put back again until [`Refill::run`].
    pub fn hold(&self) {
        let mut state = self.shared.state();
        state.runs = false;
        state.epoch += 1;
        self.shared.cut.store(true, Ordering::SeqCst);
        if state.calling {
            self.kick();
            let (state, waited) = self
                .shared
                .changed
                .wait_timeout_while(state, CUT_WITHIN, |state| state.calling)
                .unwrap_or_else(PoisonError::into_inner);
            drop(state);
            if waited.timed_out() {
                tracing::warn!(
                    "the refill of the machine's memory did not stop within {CUT_WITHIN:?} of its hold"
                );
            }
        }
    }

    /// Lets the refill go on, the machine's processors running again.
    pub fn run(&self) {
        let mut state = self.shared.state();
        state.runs = true;
        self.shared.changed.notify_all();
    }

    /// The helper processor, held: for its clocks to follow the machine's
    /// while the machine is held still, when no call of the refill is under
    /// way.
    pub fn helper(&self) -> MutexGuard<'_, VcpuFd> {
        self.shared
            .helper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Pages put back so far, and passes that put back all there was.
    pub fn filled(&self) -> (u64, u64) {
        let state = self.shared.state();
        (state.filled, state.passes)
    }

    fn kick(&self) {
        if let Some(thread) = self.shared.thread.get() {
            // SAFETY: the refill's thread lives until it is joined in Drop,
            // which only this value does; the signal's handler is installed.
            unsafe { libc::pthread_kill(*thread, super::vcpu::kick_signal()) };
        }
    }
}

impl Drop for Refill {
    fn drop(&mut self) {
        {
            let mut state = self.shared.state();
            state.ending = true;
            state.runs = false;
            self.shared.cut.store(true, Ordering::SeqCst);
            self.shared.changed.notify_all();
            if state.calling {
                self.kick();
            }
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// What a pass came to.
#[derive(Debug)]
enum Passed {
    Whole,
    Cut,
    Failed,
}

fn drive(shared: &Shared, memory: &GuestMemoryMmap) {
    // SAFETY: pthread_self has no preconditions.
    let _ = shared.thread.set(unsafe { libc::pthread_self() });
    let pagemap = match File::open("/proc/self/pagemap") {
        Ok(pagemap) => pagemap,
        Err(error) => {
            tracing::warn!(%error, "the refill cannot read which pages the host has: nothing is put back");
            return;
        }
    };
    loop {
        let epoch = {
            let state = shared
                .changed
                .wait_while(shared.state(), |state| {
                    !state.ending && !(state.runs && state.due)
                })
                .unwrap_or_else(PoisonError::into_inner);
            if state.ending {
                return;
            }
            state.epoch
        };
        let (began, before) = (std::time::Instant::now(), shared.state().filled);
        match pass(shared, memory, &pagemap, epoch) {
            Passed::Whole => {
                let mut state = shared.state();
                if state.epoch == epoch {
                    state.due = false;
                    state.passes += 1;
                }
                tracing::debug!(
                    pages = state.filled - before,
                    took_ms = began.elapsed().as_millis(),
                    passes = state.passes,
                    "a pass of the refill put the machine's memory back in its processors' sight"
                );
            }
            Passed::Cut => {}
            Passed::Failed => {
                let mut state = shared.state();
                state.due = false;
            }
        }
    }
}

/// One pass over every region, a slice at a time, each slice only while the
/// machine runs and nothing took its memory out of sight since `epoch`.
fn pass(shared: &Shared, memory: &GuestMemoryMmap, pagemap: &File, epoch: u64) -> Passed {
    for region in memory.iter() {
        let start = region.start_addr().0;
        let host = region.as_ptr().addr() as u64;
        let mut at = 0;
        while at < region.len() {
            {
                let mut state = shared.state();
                if state.ending || !state.runs || state.epoch != epoch {
                    return Passed::Cut;
                }
                state.calling = true;
                shared.cut.store(false, Ordering::SeqCst);
            }
            let size = SLICE.min(region.len() - at);
            let put = slice(shared, pagemap, start + at, host + at, size);
            let mut state = shared.state();
            state.calling = false;
            shared.changed.notify_all();
            match put {
                Ok(pages) => state.filled += pages,
                Err(SliceEnd::Cut) => return Passed::Cut,
                Err(SliceEnd::Failed) => return Passed::Failed,
            }
            drop(state);
            at += size;
        }
    }
    Passed::Whole
}

/// Puts back, in the slice of `size` bytes at `gpa` (at `host` in the vmm),
/// each run of pages the host has mapped: none it would have to fault in
/// (a hole of the machine's memory, a page put away), which would allocate
/// or bring back what the machine is not using.
fn slice(shared: &Shared, pagemap: &File, gpa: u64, host: u64, size: u64) -> Result<u64, SliceEnd> {
    let pages = usize::try_from(size / PAGE).unwrap_or(0);
    let mut entries = vec![0u8; pages * 8];
    if pagemap
        .read_exact_at(&mut entries, host / PAGE * 8)
        .is_err()
    {
        return Err(SliceEnd::Failed);
    }
    let present = |page: usize| {
        let bytes: [u8; 8] = entries[page * 8..page * 8 + 8]
            .try_into()
            .unwrap_or_default();
        u64::from_le_bytes(bytes) & PRESENT != 0
    };
    let helper = shared.helper.lock().unwrap_or_else(PoisonError::into_inner);
    let mut filled = 0;
    let mut page = 0;
    while page < pages {
        if !present(page) {
            page += 1;
            continue;
        }
        let first = page;
        while page < pages && present(page) {
            page += 1;
        }
        let run = (page - first) as u64;
        pre_fault(shared, &helper, gpa + first as u64 * PAGE, run * PAGE)?;
        filled += run;
    }
    Ok(filled)
}

/// How a slice ended short.
enum SliceEnd {
    /// Kicked: whether the machine still runs is looked at again.
    Cut,
    /// What KVM refuses: this pass ends.
    Failed,
}

fn pre_fault(shared: &Shared, helper: &VcpuFd, gpa: u64, size: u64) -> Result<(), SliceEnd> {
    let end = gpa + size;
    let mut range = PreFault::default();
    let mut at = gpa;
    while at < end {
        if shared.cut.load(Ordering::SeqCst) {
            return Err(SliceEnd::Cut);
        }
        if range.size == 0 {
            range = PreFault {
                gpa: at,
                size: CALL.min(end - at),
                ..PreFault::default()
            };
        }
        // SAFETY: a vcpu's fd and a struct of the ioctl's own layout, which
        // KVM reads and writes and which outlives the call.
        let done = unsafe { libc::ioctl(helper.as_raw_fd(), PRE_FAULT_MEMORY, &raw mut range) };
        if done >= 0 {
            at = range.gpa;
            continue;
        }
        let error = std::io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::EINTR) => return Err(SliceEnd::Cut),
            Some(libc::EAGAIN) => {}
            // Outside the memory KVM maps for the machine: nothing to put back.
            Some(libc::ENOENT) => return Ok(()),
            Some(libc::EOPNOTSUPP) => {
                UNSUPPORTED.store(true, Ordering::Relaxed);
                tracing::info!(%error, "this host's KVM does not put a machine's memory back in sight after all: no machine is refilled from now on");
                return Err(SliceEnd::Failed);
            }
            _ => {
                tracing::warn!(%error, gpa = range.gpa, "the machine's memory is not put back in its processors' sight");
                return Err(SliceEnd::Failed);
            }
        }
    }
    Ok(())
}

/// Whether this host is itself a guest, as its own processors say (the
/// hypervisor bit of CPUID leaf 1), read once. An arm64 host's ID registers
/// say no such thing, and nothing is put back there yet.
pub(crate) fn host_is_a_guest() -> bool {
    static GUEST: OnceLock<bool> = OnceLock::new();
    *GUEST.get_or_init(|| {
        #[cfg(target_arch = "x86_64")]
        {
            let leaf = std::arch::x86_64::__cpuid(1);
            leaf.ecx & (1 << 31) != 0
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            false
        }
    })
}

/// Whether a machine's memory is put back in its processors' sight after its
/// state is taken while it runs on (a capture): not on a host that is itself
/// a guest, where the machine's first write to each page put back costs a
/// flush of its processors' TLBs through the host's hypervisor. A start, a
/// wake and an arrival put back as before ([`Refill::start`]).
pub(crate) fn puts_back_after_a_save() -> bool {
    static SAID: std::sync::Once = std::sync::Once::new();
    let guest = host_is_a_guest();
    if guest {
        SAID.call_once(|| {
            tracing::info!("this host is itself a guest: after a capture the machine's memory is not put back in its processors' sight, as each first write to a page put back would cost a flush of its processors' TLBs through the host's own hypervisor");
        });
    }
    !guest
}

#[cfg(all(test, target_arch = "x86_64"))]
mod tests {
    use std::time::Instant;

    use kvm_bindings::kvm_segment;
    use kvm_ioctls::{Kvm, VcpuExit};
    use vm_memory::{Bytes, GuestAddress};

    use super::*;

    /// The vmm's own reading of whether its host is a guest is the kernel's:
    /// the `hypervisor` flag of /proc/cpuinfo is that same bit.
    #[test]
    fn a_host_is_a_guest_as_its_kernel_says() {
        let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").expect("this host says");
        let said = cpuinfo
            .lines()
            .find(|line| line.starts_with("flags"))
            .is_some_and(|flags| flags.split_whitespace().any(|flag| flag == "hypervisor"));
        assert_eq!(host_is_a_guest(), said);
        assert_eq!(puts_back_after_a_save(), !said);
    }

    const CODE: u64 = 0x1000;
    const DATA: u64 = 0x20_0000;
    const MIB: u64 = 1 << 20;

    /// A machine of one processor in flat 32-bit mode, no interrupt chip, and
    /// `size` bytes from DATA on, of which the host has written `written`;
    /// its code reads one byte a page of [DATA, DATA + `read`) and goes out
    /// on port 0x80.
    struct Machine {
        vm: VmFd,
        runner: VcpuFd,
        memory: GuestMemoryMmap,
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

    fn machine(size: u64, written: u64) -> Option<Machine> {
        let vm = Kvm::new().expect("KVM").create_vm().expect("a VM");
        if !possible(&vm) {
            eprintln!("this host's KVM cannot refill: nothing to test");
            return None;
        }
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(
            GuestAddress(0),
            usize::try_from(DATA + size).expect("a size of this host"),
        )])
        .expect("memory");
        // In pages of 4 KiB, as a machine's memory from the host module is:
        // in large pages (THP) a first touch out of sight costs a fault each
        // 2 MiB, a whole refill takes no time, and neither is what is tested.
        for region in memory.iter() {
            // SAFETY: the region's own live mapping, whole.
            let advised = unsafe {
                libc::madvise(
                    region.as_ptr().cast(),
                    region.len().try_into().expect("a size of this host"),
                    libc::MADV_NOHUGEPAGE,
                )
            };
            assert_eq!(advised, 0, "{}", std::io::Error::last_os_error());
        }
        super::super::memory::register(&vm, &memory).expect("its slots");
        // loop: mov eax,[esi]; add esi,0x1000; cmp esi,edi; jb loop; out 0x80,al
        let code = [
            0x8b, 0x06, 0x81, 0xc6, 0x00, 0x10, 0x00, 0x00, 0x39, 0xfe, 0x72, 0xf4, 0xe6, 0x80,
        ];
        memory
            .write_slice(&code, GuestAddress(CODE))
            .expect("its code");
        let page = vec![1u8; usize::try_from(MIB).expect("a size of this host")];
        for at in (0..written).step_by(usize::try_from(MIB).expect("a size of this host")) {
            memory
                .write_slice(&page, GuestAddress(DATA + at))
                .expect("written");
        }
        let runner = vm.create_vcpu(0).expect("a processor");
        let mut sregs = runner.get_sregs().expect("sregs");
        sregs.cs = flat(0x8, 0xb);
        sregs.ds = flat(0x10, 0x3);
        sregs.es = sregs.ds;
        sregs.ss = sregs.ds;
        sregs.cr0 |= 1;
        runner.set_sregs(&sregs).expect("flat mode");
        Some(Machine { vm, runner, memory })
    }

    impl Machine {
        /// How long the machine takes to read a byte of each page of the
        /// first `read` bytes from DATA.
        fn reads(&mut self, read: u64) -> Duration {
            let mut regs = self.runner.get_regs().expect("regs");
            regs.rip = CODE;
            regs.rsi = DATA;
            regs.rdi = DATA + read;
            regs.rflags = 2;
            self.runner.set_regs(&regs).expect("regs");
            let started = Instant::now();
            match self.runner.run().expect("it runs") {
                VcpuExit::IoOut(0x80, _) => {}
                other => panic!("the machine left as {other:?}"),
            }
            started.elapsed()
        }

        /// Takes KVM's mappings of [DATA, DATA + size) away, as a
        /// write-protect of the memory does: read-only, then back.
        fn out_of_sight(&self, size: u64) {
            let region = self.memory.iter().next().expect("a region");
            let at = region
                .as_ptr()
                .wrapping_add(usize::try_from(DATA).expect("a size of this host"))
                .cast();
            let size = usize::try_from(size).expect("a size of this host");
            // SAFETY: the range lies inside the region's live mapping.
            unsafe {
                assert_eq!(libc::mprotect(at, size, libc::PROT_READ), 0);
                assert_eq!(
                    libc::mprotect(at, size, libc::PROT_READ | libc::PROT_WRITE),
                    0
                );
            }
        }

        fn present(&self, from: u64, size: u64) -> u64 {
            let region = self.memory.iter().next().expect("a region");
            let host = region.as_ptr().addr() as u64 + from;
            let pagemap = File::open("/proc/self/pagemap").expect("pagemap");
            let mut entries =
                vec![0u8; usize::try_from(size / PAGE * 8).expect("a size of this host")];
            pagemap
                .read_exact_at(&mut entries, host / PAGE * 8)
                .expect("read");
            entries
                .chunks(8)
                .filter(|entry| {
                    u64::from_le_bytes((*entry).try_into().expect("eight bytes")) & PRESENT != 0
                })
                .count() as u64
        }

        fn refill(&self, due: bool, runs: bool) -> Refill {
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(8);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let helper = self.vm.create_vcpu(id).expect("the helper");
            Refill::start(helper, self.memory.clone(), due, runs)
        }
    }

    fn whole(refill: &Refill, passes: u64) {
        let until = Instant::now() + Duration::from_secs(60);
        while refill.filled().1 < passes {
            assert!(Instant::now() < until, "the refill did not end");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// What the machine reads first after its memory was out of its
    /// processors' sight costs it no fault once it is put back, and only
    /// what the host has is put back: nothing is allocated where the machine
    /// never wrote.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn what_the_host_has_is_put_back_in_sight_and_nothing_else() {
        const SIZE: u64 = 256 * MIB;
        const WRITTEN: u64 = 128 * MIB;
        let Some(mut machine) = machine(SIZE, WRITTEN) else {
            return;
        };
        let _ = machine.reads(WRITTEN);
        machine.out_of_sight(WRITTEN);
        let cold = machine.reads(WRITTEN);
        machine.out_of_sight(WRITTEN);
        let untouched = machine.present(DATA + WRITTEN, SIZE - WRITTEN);
        let refill = machine.refill(true, true);
        whole(&refill, 1);
        let (filled, _) = refill.filled();
        assert!(
            filled >= WRITTEN / PAGE,
            "every page written is put back: {filled}"
        );
        assert_eq!(
            machine.present(DATA + WRITTEN, SIZE - WRITTEN),
            untouched,
            "nothing is faulted in where the host had nothing"
        );
        let after = machine.reads(WRITTEN);
        println!(
            "virtax-try: the first read of 128 MiB out of sight: {cold:?}; once put back: {after:?}"
        );
        assert!(
            after * 4 < cold,
            "put back, the first read costs no fault: {after:?} against {cold:?}"
        );
    }

    /// A hold of the refill cuts what is under way short at once and puts
    /// nothing back until it runs again; dropped, it ends at once.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_held_refill_stops_at_once_and_puts_nothing_back_until_it_runs() {
        const SIZE: u64 = 1024 * MIB;
        let Some(machine) = machine(SIZE, SIZE) else {
            return;
        };
        machine.out_of_sight(SIZE);
        let refill = machine.refill(true, true);
        // Held once it is under way, however fast this host puts back.
        let until = Instant::now() + Duration::from_secs(10);
        while refill.filled().0 == 0 {
            assert!(Instant::now() < until, "the refill did not begin");
            std::thread::yield_now();
        }
        let held = Instant::now();
        refill.hold();
        let took = held.elapsed();
        let (at_hold, passes) = refill.filled();
        assert_eq!(passes, 0, "held before it ended");
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(refill.filled().0, at_hold, "nothing is put back while held");
        println!("virtax-try: a hold of a refill under way returned in {took:?}");
        assert!(
            took < Duration::from_millis(5),
            "the hold waits on nothing: {took:?}"
        );
        refill.run();
        whole(&refill, 1);
        let again = machine.refill(true, true);
        std::thread::sleep(Duration::from_millis(10));
        let ending = Instant::now();
        drop(again);
        assert!(
            ending.elapsed() < Duration::from_millis(100),
            "it ends at once"
        );
    }

    /// A refill made for a machine that comes held puts nothing back until
    /// it runs, and one with nothing due puts nothing back at all.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_refill_waits_for_its_machine_to_run_and_for_its_memory_to_be_out_of_sight() {
        let Some(machine) = machine(64 * MIB, 64 * MIB) else {
            return;
        };
        let held = machine.refill(true, false);
        let idle = machine.refill(false, true);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(held.filled(), (0, 0));
        assert_eq!(idle.filled(), (0, 0));
        held.run();
        whole(&held, 1);
        idle.due();
        whole(&idle, 1);
    }

    /// A refill that puts nothing back (its helper not set, or its thread not
    /// made) keeps its helper for the machine's clocks, and nothing it is told
    /// puts anything back.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn an_idle_refill_puts_nothing_back_and_keeps_its_helper() {
        let Some(machine) = machine(64 * MIB, 64 * MIB) else {
            return;
        };
        machine.out_of_sight(64 * MIB);
        let idle = Refill::idle(machine.vm.create_vcpu(40).expect("the helper"));
        idle.due();
        idle.run();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(idle.filled(), (0, 0), "nothing is put back");
        let _clocked = idle.helper();
        idle.hold();
    }
}
