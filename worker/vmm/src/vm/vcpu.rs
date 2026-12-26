use std::cell::Cell;
use std::os::unix::thread::JoinHandleExt;
use std::ptr::null_mut;
use std::sync::{Arc, Condvar, Mutex, Once};
use std::thread::JoinHandle;
use std::time::Duration;

use kvm_bindings::kvm_run;
use kvm_ioctls::{VcpuExit, VcpuFd};
use tokio::sync::mpsc::UnboundedSender;

use super::Ending;
use super::bus::{Bus, lock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wanted {
    Run,
    Pause,
    Stop,
}

struct GateState {
    wanted: Wanted,
    parked: usize,
    present: Vec<bool>,
    /// Whether the processors are held back for a while by a throttle, as a
    /// pause holds them, without the machine being wanted paused.
    throttled: bool,
}

pub struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
}

impl Gate {
    pub fn new(wanted: Wanted, present: Vec<bool>) -> Self {
        Self {
            state: Mutex::new(GateState {
                wanted,
                parked: 0,
                present,
                throttled: false,
            }),
            changed: Condvar::new(),
        }
    }

    pub fn set_present(&self, id: usize, present: bool) {
        if let Some(slot) = lock(&self.state).present.get_mut(id) {
            *slot = present;
        }
        self.changed.notify_all();
    }

    pub fn present(&self) -> Vec<bool> {
        lock(&self.state).present.clone()
    }

    pub fn set(&self, wanted: Wanted) {
        lock(&self.state).wanted = wanted;
        self.changed.notify_all();
    }

    fn set_throttled(&self, throttled: bool) {
        lock(&self.state).throttled = throttled;
        self.changed.notify_all();
    }

    fn wanted(&self) -> Wanted {
        lock(&self.state).wanted
    }

    fn wanted_by(&self, id: usize) -> Wanted {
        let state = lock(&self.state);
        match state.wanted {
            Wanted::Run if state.throttled || !state.present.get(id).copied().unwrap_or(false) => {
                Wanted::Pause
            }
            wanted => wanted,
        }
    }

    fn park(&self, id: usize) -> Wanted {
        let mut state = lock(&self.state);
        state.parked += 1;
        self.changed.notify_all();
        while state.wanted == Wanted::Pause
            || (state.wanted == Wanted::Run
                && (state.throttled || !state.present.get(id).copied().unwrap_or(false)))
        {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.parked -= 1;
        self.changed.notify_all();
        state.wanted
    }

    fn all_parked(&self, count: usize, patience: Duration) -> bool {
        let state = lock(&self.state);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, patience, |state| {
                state.wanted == Wanted::Pause && state.parked < count
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.parked >= count
    }
}

thread_local! {
    static RUN: Cell<*mut kvm_run> = const { Cell::new(null_mut()) };
}

extern "C" fn kicked(_: libc::c_int) {
    RUN.with(|run| {
        let run = run.get();
        if !run.is_null() {
            // SAFETY: the pointer is this thread's own mapping of its vcpu's kvm_run, set while the vcpu runs on it.
            unsafe { (*run).immediate_exit = 1 };
        }
    });
}

fn kick_signal() -> libc::c_int {
    libc::SIGRTMIN() + 4
}

fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // SAFETY: a zeroed sigaction is valid, and the handler only writes through a thread-local pointer.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = kicked as *const () as usize;
            libc::sigemptyset(&raw mut action.sa_mask);
            libc::sigaction(kick_signal(), &raw const action, null_mut());
        }
    });
}

pub struct Buses {
    #[cfg(target_arch = "aarch64")]
    pub(super) affinity: Option<nix::sched::CpuSet>,
    pub ports: Bus,
    pub memory: Bus,
    pub psci: super::arch::Psci,
    /// What the machine is shown read-only (its assets), by guest address:
    /// cache maintenance there is stepped over on arm64 (arch's abort.rs).
    pub readonly: Vec<std::ops::Range<u64>>,
}

/// Interrupts processor thread `thread` out of KVM_RUN.
pub fn kick_thread(thread: libc::pthread_t) {
    // SAFETY: the caller names a processor's thread, which lives as long as
    // the machine's processors; the signal's handler is installed.
    unsafe { libc::pthread_kill(thread, kick_signal()) };
}

pub struct Processor {
    thread: JoinHandle<()>,
}

/// What a pause found of the machine's processors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Paused {
    /// Each is held still where it was.
    Whole,
    /// One's thread had ended (the machine powered off or reset, or KVM
    /// failed it): the machine is ending, and its state is not to be taken.
    Ended,
}

pub type Vcpu = Arc<Mutex<VcpuFd>>;

pub struct Processors {
    gate: Arc<Gate>,
    running: Vec<Processor>,
    vcpus: Vec<Vcpu>,
    share: Arc<std::sync::atomic::AtomicU64>,
    throttler: Mutex<Option<JoinHandle<()>>>,
}

/// How long one turn of a throttle is: the processors run its share of it
/// and are held back the rest.
const TURN: Duration = Duration::from_millis(10);

impl Processors {
    pub fn start(
        gate: Arc<Gate>,
        vcpus: Vec<VcpuFd>,
        buses: Arc<Buses>,
        endings: UnboundedSender<Ending>,
    ) -> std::io::Result<Self> {
        install();
        buses.psci.seed(&vcpus);
        let vcpus: Vec<Vcpu> = vcpus
            .into_iter()
            .map(|vcpu| Arc::new(Mutex::new(vcpu)))
            .collect();
        let mut running = Vec::with_capacity(vcpus.len());
        for (id, vcpu) in vcpus.iter().cloned().enumerate() {
            let gate = gate.clone();
            let buses = buses.clone();
            let endings = endings.clone();
            let thread = std::thread::Builder::new()
                .name(format!("virtax-cpu-{id}"))
                .spawn(move || run(id, vcpu, &gate, &buses, &endings))?;
            running.push(Processor { thread });
        }
        Ok(Self {
            gate,
            running,
            vcpus,
            share: Arc::new(std::sync::atomic::AtomicU64::new(1.0f64.to_bits())),
            throttler: Mutex::new(None),
        })
    }

    /// Lets the processors run only `share` of the time, from just above 0
    /// to 1; 1 lets them run freely again. A paused machine stays paused.
    pub fn throttle(&self, share: f64) {
        let share = share.clamp(0.01, 1.0);
        self.share
            .store(share.to_bits(), std::sync::atomic::Ordering::Relaxed);
        let mut throttler = lock(&self.throttler);
        if share >= 1.0 {
            if let Some(running) = throttler.take() {
                let _ = running.join();
            }
            self.gate.set_throttled(false);
            return;
        }
        if throttler
            .as_ref()
            .is_some_and(|running| !running.is_finished())
        {
            return;
        }
        let (gate, shared) = (self.gate.clone(), self.share.clone());
        let threads: Vec<libc::pthread_t> = self
            .running
            .iter()
            .map(|processor| processor.thread.as_pthread_t())
            .collect();
        let spawned = std::thread::Builder::new()
            .name("virtax-throttle".into())
            .spawn(move || {
                loop {
                    let share = f64::from_bits(shared.load(std::sync::atomic::Ordering::Relaxed));
                    if share >= 1.0 || gate.wanted() == Wanted::Stop {
                        gate.set_throttled(false);
                        return;
                    }
                    gate.set_throttled(false);
                    std::thread::sleep(TURN.mul_f64(share));
                    gate.set_throttled(true);
                    for thread in &threads {
                        // SAFETY: the processors' threads are joined only after this thread is stopped and joined (Processors::drop), so each pthread_t is valid; the signal's handler is installed.
                        unsafe { libc::pthread_kill(*thread, kick_signal()) };
                    }
                    std::thread::sleep(TURN.mul_f64(1.0 - share));
                }
            });
        match spawned {
            Ok(running) => *throttler = Some(running),
            Err(error) => tracing::warn!(%error, "cannot throttle the machine's processors"),
        }
    }

    pub fn vcpus(&self) -> &[Vcpu] {
        &self.vcpus
    }

    pub fn present(&self) -> Vec<bool> {
        self.gate.present()
    }

    pub fn kick(&self) {
        for processor in &self.running {
            // SAFETY: the thread has not been joined, so its pthread_t is valid; the signal's handler is installed.
            unsafe { libc::pthread_kill(processor.thread.as_pthread_t(), kick_signal()) };
        }
    }

    /// Holds the machine's processors still: returns once each processor
    /// whose thread still runs has parked. A processor whose thread ended (the
    /// machine powered off, reset, or KVM failed it) never parks, and is not
    /// waited on: the pause says so. A parked processor runs nothing, so none
    /// ends while the machine is held.
    pub fn pause(&self) -> Paused {
        self.gate.set(Wanted::Pause);
        self.kick();
        while !self
            .gate
            .all_parked(self.still_running(), Duration::from_millis(20))
        {
            if self.gate.wanted() != Wanted::Pause {
                break;
            }
            self.kick();
        }
        match self.still_running() < self.running.len() {
            true => Paused::Ended,
            false => Paused::Whole,
        }
    }

    pub fn resume(&self) {
        self.gate.set(Wanted::Run);
    }

    /// How many of the processors' threads have not ended.
    fn still_running(&self) -> usize {
        self.running
            .iter()
            .filter(|processor| !processor.thread.is_finished())
            .count()
    }
}

impl Drop for Processors {
    fn drop(&mut self) {
        self.throttle(1.0);
        self.gate.set(Wanted::Stop);
        for processor in std::mem::take(&mut self.running) {
            while !processor.thread.is_finished() {
                // SAFETY: the thread has not been joined, so its pthread_t is valid; the signal's handler is installed.
                unsafe { libc::pthread_kill(processor.thread.as_pthread_t(), kick_signal()) };
                std::thread::sleep(Duration::from_millis(5));
            }
            let _ = processor.thread.join();
        }
    }
}

fn settle(vcpu: &mut VcpuFd) {
    vcpu.set_kvm_immediate_exit(1);
    match vcpu.run() {
        Err(error) if error.errno() == libc::EINTR => {}
        Ok(exit) => tracing::debug!(?exit, "a processor left while settling"),
        Err(error) => tracing::warn!(%error, "a processor cannot settle"),
    }
    vcpu.set_kvm_immediate_exit(0);
}

fn run(id: usize, cell: Vcpu, gate: &Gate, buses: &Buses, endings: &UnboundedSender<Ending>) {
    #[cfg(target_arch = "aarch64")]
    if let Some(allowed) = &buses.affinity
        && let Err(error) = nix::sched::sched_setaffinity(nix::unistd::Pid::from_raw(0), allowed)
    {
        let _ = endings.send(Ending::Crash(format!(
            "cannot place ARM vCPU {id}: {error}"
        )));
        return;
    }
    RUN.with(|run| run.set(lock(&cell).get_kvm_run()));
    // SAFETY: pthread_self has no preconditions.
    buses.psci.here(id, unsafe { libc::pthread_self() });
    let ending = loop {
        match gate.wanted_by(id) {
            Wanted::Run => {}
            Wanted::Pause => {
                let mut vcpu = lock(&cell);
                // A start the machine was answered SUCCESS for is applied
                // before the pause, so that a state taken now has it.
                buses.psci.before_run(id, &vcpu);
                settle(&mut vcpu);
                drop(vcpu);
                match gate.park(id) {
                    Wanted::Stop => break None,
                    _ => continue,
                }
            }
            Wanted::Stop => break None,
        }
        let mut vcpu = lock(&cell);
        buses.psci.before_run(id, &vcpu);
        match vcpu.run() {
            Ok(VcpuExit::IoIn(port, data)) => buses.ports.read(u64::from(port), data),
            Ok(VcpuExit::IoOut(port, data)) => buses.ports.write(u64::from(port), data),
            Ok(VcpuExit::MmioRead(address, data)) => buses.memory.read(address, data),
            Ok(VcpuExit::MmioWrite(address, data)) => buses.memory.write(address, data),
            Ok(VcpuExit::Shutdown) => break Some(Ending::Reset),
            Ok(VcpuExit::SystemEvent(kind, _)) => match kind {
                kvm_bindings::KVM_SYSTEM_EVENT_SHUTDOWN => break Some(Ending::PowerOff),
                kvm_bindings::KVM_SYSTEM_EVENT_RESET => break Some(Ending::Reset),
                other => {
                    break Some(Ending::Crash(
                        super::Fault::Faulted.said(&format!("system event {other}")),
                    ));
                }
            },
            Ok(VcpuExit::Hlt) => std::thread::yield_now(),
            Ok(VcpuExit::FailEntry(reason, cpu)) => {
                break Some(Ending::Crash(
                    super::Fault::Refused("to enter a processor of the machine")
                        .said(&format!("entry failed on cpu {cpu}: {reason:#x}")),
                ));
            }
            Ok(VcpuExit::InternalError) => {
                break Some(Ending::Crash(
                    super::Fault::Refused("to go on running a processor of the machine")
                        .said("KVM internal error"),
                ));
            }
            Ok(VcpuExit::Hypercall(call)) => {
                let function = call.nr;
                buses.psci.call(id, &vcpu, function, kick_thread);
            }
            #[cfg(target_arch = "aarch64")]
            Ok(VcpuExit::Unsupported(kvm_bindings::KVM_EXIT_ARM_NISV)) => {
                if let Err(words) = super::arch::without_syndrome(&mut vcpu, &buses.readonly) {
                    break Some(Ending::Crash(super::Fault::Faulted.said(&words)));
                }
            }
            Ok(other) => tracing::debug!(exit = ?other, "unhandled exit"),
            Err(error) if matches!(error.errno(), libc::EINTR | libc::EAGAIN) => {
                vcpu.set_kvm_immediate_exit(0);
            }
            Err(error) => {
                let fault = super::Fault::of_run(&std::io::Error::from_raw_os_error(error.errno()));
                break Some(Ending::Crash(
                    fault.said(&format!("cannot run a processor: {error}")),
                ));
            }
        }
    };
    RUN.with(|run| run.set(null_mut()));
    tracing::debug!(?ending, "a processor stops");
    if let Some(ending) = ending {
        let _ = endings.send(ending);
    }
}

#[cfg(test)]
#[path = "vcpu_pause_tests.rs"]
mod pause_tests;
