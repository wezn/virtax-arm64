use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use super::bus::{Device, lock, read_le, write_le};
use super::hotplug::{Event, Hotplug};
use super::vcpu::Gate;

pub const SIZE: u64 = 0x400;
pub const PRESENT: u32 = 1;
pub const INSERTING: u32 = 2;
pub const REMOVING: u32 = 4;
pub const EJECT: u32 = 8;
/// The host's own: it asked for the processor back. Never shown to the
/// machine, nor cleared by it; REMOVING is only what the machine is told.
const ASKED: u32 = 1 << 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removed {
    ByTheMachine,
    Kept,
}

type Watch = Box<dyn Fn(&[bool]) + Send + Sync>;
type Stopped = Box<dyn Fn(usize) -> bool + Send + Sync>;
type Added = Box<dyn Fn(usize) + Send + Sync>;

pub struct Presence {
    watch: std::sync::OnceLock<Watch>,
    stopped: std::sync::OnceLock<Stopped>,
    added: std::sync::OnceLock<Added>,
    flags: Mutex<Vec<u32>>,
    changing: Condvar,
    gate: Arc<Gate>,
    hotplug: Arc<Hotplug>,
    told: tokio::sync::watch::Sender<u64>,
}

impl Presence {
    pub fn new(
        gate: Arc<Gate>,
        hotplug: Arc<Hotplug>,
        told: tokio::sync::watch::Sender<u64>,
    ) -> Self {
        let flags = gate
            .present()
            .iter()
            .map(|present| if *present { PRESENT } else { 0 })
            .collect();
        Self {
            watch: std::sync::OnceLock::new(),
            stopped: std::sync::OnceLock::new(),
            added: std::sync::OnceLock::new(),
            flags: Mutex::new(flags),
            changing: Condvar::new(),
            gate,
            hotplug,
            told,
        }
    }

    /// Has `watch` told the processors the machine is given, each time they
    /// change: on a host where the machine learns them so.
    pub fn watch(&self, watch: Watch) {
        let _ = self.watch.set(watch);
    }

    /// Has `stopped` say whether the machine itself has stopped a processor,
    /// on a host where it may (PSCI's CPU_OFF on arm64): one it no longer runs
    /// is taken back at once when fewer are asked for, never waited on.
    pub fn stopped_by(&self, stopped: Stopped) {
        let _ = self.stopped.set(stopped);
    }

    /// Has `added` told of each processor given again before it is given, on
    /// a host that keeps whether the machine runs it (arm64's PSCI): one
    /// given again is off until the machine starts it.
    pub fn added_by(&self, added: Added) {
        let _ = self.added.set(added);
    }

    fn changed(&self) {
        if let Some(watch) = self.watch.get() {
            watch(&self.given_all());
        }
    }

    /// Each processor, whether the machine is given it.
    pub fn given_all(&self) -> Vec<bool> {
        lock(&self.flags)
            .iter()
            .map(|flags| flags & PRESENT != 0 && flags & ASKED == 0)
            .collect()
    }

    /// Whether processor `id` is the machine's and not being taken away.
    pub fn given(&self, id: usize) -> bool {
        self.read(id) & (PRESENT | ASKED) == PRESENT
    }

    /// Whether the host is taking processor `id` away.
    pub fn removing(&self, id: usize) -> bool {
        self.read(id) & ASKED != 0
    }

    /// The machine turned processor `id` off by itself, once it is stopped:
    /// `on` is cleared before a removal is looked for, as [`Presence::remove`]
    /// marks the removal before it reads `on`, so that one of the two sees
    /// the other and the processor is given up.
    pub fn turned_off(&self, id: usize, on: &std::sync::atomic::AtomicBool) {
        on.store(false, std::sync::atomic::Ordering::SeqCst);
        if self.removing(id) {
            self.given_up(id);
        }
    }

    /// The machine gave processor `id` up, as an eject says on x86-64.
    pub fn given_up(&self, id: usize) {
        self.write(id, EJECT);
    }

    pub fn count(&self) -> usize {
        lock(&self.flags)
            .iter()
            .filter(|flags| *flags & PRESENT != 0)
            .count()
    }

    pub fn add(&self, id: usize) -> std::io::Result<()> {
        {
            let mut flags = lock(&self.flags);
            let Some(flag) = flags.get_mut(id) else {
                return Ok(());
            };
            // Told before it is present, so no start of it is undone.
            if *flag & PRESENT == 0
                && let Some(added) = self.added.get()
            {
                added(id);
            }
            *flag = PRESENT | INSERTING;
        }
        self.gate.set_present(id, true);
        self.told.send_modify(|count| *count += 1);
        self.changed();
        self.hotplug.raise(Event::Processors)
    }

    pub fn remove(&self, id: usize, patience: Duration) -> std::io::Result<Removed> {
        {
            let mut flags = lock(&self.flags);
            match flags.get_mut(id) {
                Some(flag) if *flag & PRESENT != 0 => {
                    *flag = (*flag & !INSERTING) | REMOVING | ASKED;
                }
                _ => return Ok(Removed::ByTheMachine),
            }
        }
        // Asked once the processor is marked as going, so that a stop of the
        // machine's racing this is seen here or gives the processor up itself.
        if self.stopped.get().is_some_and(|stopped| stopped(id)) {
            tracing::info!(
                processor = id,
                "the machine had stopped the processor by itself: it is taken at once"
            );
            self.given_up(id);
            self.changed();
            return Ok(Removed::ByTheMachine);
        }
        self.changed();
        // The machine never heard the ask: the processor is left as it was
        // before it, as a removal not given up in time is.
        if let Err(error) = self.hotplug.raise(Event::Processors) {
            if let Some(flag) = lock(&self.flags).get_mut(id) {
                *flag &= !(REMOVING | ASKED);
            }
            self.changed();
            return Err(error);
        }
        let deadline = Instant::now() + patience;
        let mut flags = lock(&self.flags);
        while flags.get(id).is_some_and(|flag| flag & PRESENT != 0) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                if let Some(flag) = flags.get_mut(id) {
                    *flag &= !(REMOVING | ASKED);
                }
                drop(flags);
                self.changed();
                return Ok(Removed::Kept);
            }
            flags = self
                .changing
                .wait_timeout(flags, left)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        Ok(Removed::ByTheMachine)
    }

    fn read(&self, id: usize) -> u32 {
        lock(&self.flags).get(id).copied().unwrap_or(0)
    }

    /// What the machine says of processor `id`: it saw it come or go
    /// (INSERTING, REMOVING), or it gives it up (EJECT). It gives up only a
    /// processor the host asked back, never the first.
    fn write(&self, id: usize, value: u32) {
        let ejected = {
            let mut flags = lock(&self.flags);
            let Some(flag) = flags.get_mut(id) else {
                return;
            };
            *flag &= !(value & (INSERTING | REMOVING));
            let ejected =
                value & EJECT != 0 && *flag & (PRESENT | ASKED) == PRESENT | ASKED && id != 0;
            if ejected {
                *flag = 0;
            }
            ejected
        };
        if ejected {
            tracing::info!(processor = id, "the machine gave up a processor");
            self.gate.set_present(id, false);
            self.told.send_modify(|count| *count += 1);
            self.changing.notify_all();
        }
    }
}

pub struct Registers(pub Arc<Presence>);

impl Device for Registers {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let id = usize::try_from(offset / 4).unwrap_or(usize::MAX);
        let value = if offset.is_multiple_of(4) {
            self.0.read(id) & !ASKED
        } else {
            0
        };
        write_le(data, u64::from(value));
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if offset.is_multiple_of(4) {
            let id = usize::try_from(offset / 4).unwrap_or(usize::MAX);
            self.0.write(id, read_le(data) as u32);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::vm::pci::Root;
    use crate::vm::vcpu::Wanted;

    /// Three processors given, with no machine under them: what they are
    /// told and what they say is the registers' alone.
    fn presence() -> Arc<Presence> {
        presence_over(Arc::new(Hotplug::without_a_machine(Arc::new(Mutex::new(
            Root::new(),
        )))))
    }

    fn presence_over(hotplug: Arc<Hotplug>) -> Arc<Presence> {
        let gate = Arc::new(Gate::new(Wanted::Run, vec![true, true, true]));
        let (told, _) = tokio::sync::watch::channel(0);
        Arc::new(Presence::new(gate, hotplug, told))
    }

    #[test]
    fn a_removal_the_machine_was_never_told_of_leaves_the_processor_as_it_was() {
        let hotplug = Arc::new(Hotplug::without_a_machine(Arc::new(
            Mutex::new(Root::new()),
        )));
        let presence = presence_over(hotplug.clone());
        presence.stopped_by(Box::new(|_| false));
        hotplug.refuse_raises();
        assert!(
            presence.remove(2, Duration::from_secs(10)).is_err(),
            "the removal says it failed"
        );
        assert!(presence.given(2), "the processor is the machine's still");
        assert!(!presence.removing(2), "and not being taken away");
        assert_eq!(presence.count(), 3);
        let off = AtomicBool::new(false);
        presence.turned_off(2, &off);
        assert!(
            presence.given(2),
            "a later stop of it by the machine gives nothing up"
        );
    }

    #[test]
    fn a_processor_the_machine_stopped_by_itself_is_taken_at_once() {
        let presence = presence();
        let off = Arc::new(AtomicBool::new(false));
        presence.stopped_by(Box::new({
            let off = off.clone();
            move |id| id == 2 && off.load(Ordering::SeqCst)
        }));
        off.store(true, Ordering::SeqCst);
        let asked = Instant::now();
        let removed = presence.remove(2, Duration::from_secs(10)).unwrap();
        assert_eq!(removed, Removed::ByTheMachine);
        assert!(
            asked.elapsed() < Duration::from_secs(1),
            "{:?}",
            asked.elapsed()
        );
        assert!(!presence.given(2));
        assert_eq!(presence.count(), 2);
    }

    #[test]
    fn a_processor_the_machine_runs_is_waited_on_and_kept_when_not_given_up() {
        let presence = presence();
        presence.stopped_by(Box::new(|_| false));
        let removed = presence.remove(2, Duration::from_millis(100)).unwrap();
        assert_eq!(removed, Removed::Kept);
        assert!(presence.given(2));
        assert_eq!(presence.count(), 3);
    }

    #[test]
    fn with_no_one_to_say_a_processor_is_stopped_it_is_waited_on_as_before() {
        let presence = presence();
        let removed = presence.remove(1, Duration::from_millis(100)).unwrap();
        assert_eq!(removed, Removed::Kept);
        assert!(presence.given(1));
    }

    /// The machine gives up only a processor the host asked back, and never
    /// the first: an EJECT of any other changes nothing.
    #[test]
    fn the_machine_gives_up_only_a_processor_the_host_asked_back() {
        let presence = presence();
        let mut registers = Registers(presence.clone());
        registers.write(0, &EJECT.to_le_bytes());
        registers.write(8, &EJECT.to_le_bytes());
        assert!(
            presence.given(0) && presence.given(2),
            "nothing was asked back"
        );
        assert_eq!(presence.count(), 3);
        let removing = {
            let presence = presence.clone();
            std::thread::spawn(move || presence.remove(2, Duration::from_secs(10)))
        };
        while !presence.removing(2) {
            std::thread::sleep(Duration::from_millis(5));
        }
        registers.write(8, &EJECT.to_le_bytes());
        assert_eq!(removing.join().unwrap().unwrap(), Removed::ByTheMachine);
        assert_eq!(presence.count(), 2);
    }

    /// What the machine clears is only what it is told: a processor the host
    /// is taking away stays so until it is given up or kept.
    #[test]
    fn the_machine_clearing_removing_leaves_the_processor_being_taken_away() {
        let presence = presence();
        presence.stopped_by(Box::new(|_| false));
        let mut registers = Registers(presence.clone());
        let removing = {
            let presence = presence.clone();
            std::thread::spawn(move || presence.remove(2, Duration::from_millis(300)))
        };
        while !presence.removing(2) {
            std::thread::sleep(Duration::from_millis(5));
        }
        registers.write(8, &REMOVING.to_le_bytes());
        assert!(!presence.given(2), "still being taken away");
        let mut shown = [0u8; 4];
        registers.read(8, &mut shown);
        assert_eq!(
            u32::from_le_bytes(shown),
            PRESENT,
            "the machine sees what it is told"
        );
        assert_eq!(removing.join().unwrap().unwrap(), Removed::Kept);
        assert!(presence.given(2), "kept, it is given again");
    }

    /// A processor the machine turns off is taken, whether it is turned off
    /// before its removal is asked for or while the removal waits for it.
    #[test]
    fn a_processor_the_machine_turns_off_is_taken_before_or_while_it_is_removed() {
        for turned_off_first in [true, false] {
            let presence = presence();
            let on = Arc::new(AtomicBool::new(true));
            presence.stopped_by(Box::new({
                let on = on.clone();
                move |id| id == 2 && !on.load(Ordering::SeqCst)
            }));
            if turned_off_first {
                presence.turned_off(2, &on);
            }
            let removing = std::thread::spawn({
                let presence = presence.clone();
                move || presence.remove(2, Duration::from_secs(10)).unwrap()
            });
            if !turned_off_first {
                while !presence.removing(2) {
                    std::thread::yield_now();
                }
                // Past its look at `on`, the removal waits for the machine.
                std::thread::sleep(Duration::from_millis(200));
            }
            let asked = Instant::now();
            if !turned_off_first {
                presence.turned_off(2, &on);
            }
            assert_eq!(removing.join().unwrap(), Removed::ByTheMachine);
            assert!(
                asked.elapsed() < Duration::from_secs(1),
                "{:?}",
                asked.elapsed()
            );
            assert!(!presence.given(2));
            assert_eq!(presence.count(), 2);
        }
    }
}
