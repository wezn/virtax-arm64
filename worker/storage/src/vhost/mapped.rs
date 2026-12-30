use std::fs::File;
use std::os::fd::AsRawFd;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use vm_memory::{GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion, MemoryRegionAddress};

#[derive(Default)]
struct Held {
    memory: Option<Arc<GuestMemoryMmap>>,
    /// Memory of an earlier table that a request in flight may still hold:
    /// let go with the newest when the session ends, so that no request
    /// writes the machine's memory after it. Each is forgotten once nothing
    /// but this holds it.
    before: Vec<Arc<GuestMemoryMmap>>,
    gone: bool,
}

/// The machine's memory as the storage server maps it from its vmm: let go at
/// once when the vmm is gone, whatever is still in flight. It also counts the
/// queues that run on it: a volume whose queues run takes requests.
#[derive(Default)]
pub struct Mapped {
    held: Mutex<Held>,
    /// Held for reading while a request reads the machine's memory for what
    /// it writes to the disk, and for writing while the memory is let go: no
    /// request reads it as it is replaced, nor after.
    reading: RwLock<()>,
    rings: std::sync::atomic::AtomicUsize,
    /// Set once the memory is let go: the session has ended, and a write of
    /// it that waits in the disk waits no more (see `engine::serving`).
    ended: Arc<std::sync::atomic::AtomicBool>,
    /// The volume's writes copied and not yet given back by its disk, by
    /// this session and the ones before it.
    landing: Arc<Landing>,
}

/// A volume's writes copied from a machine's memory and not yet given back
/// by its disk, whichever session copied them: a new session of the volume
/// starts only once there are none, so that a write of a session that has
/// ended never lands after the new session's writes to the same sectors.
#[derive(Default)]
pub struct Landing {
    count: Mutex<usize>,
    landed: std::sync::Condvar,
}

impl Landing {
    fn begin(&self) {
        *locked(&self.count) += 1;
    }

    fn end(&self) {
        let mut count = locked(&self.count);
        *count -= 1;
        if *count == 0 {
            self.landed.notify_all();
        }
    }

    /// Waits until every write copied before is given back by the disk, or
    /// until `ended` says the waiting session has ended: whether they were.
    /// It never goes on early: a write of the session before that landed
    /// after this one's would put older bytes over newer.
    fn wait(&self, volume: &str, ended: impl Fn() -> bool) -> bool {
        let started = std::time::Instant::now();
        let mut said = started;
        let mut count = locked(&self.count);
        while *count > 0 {
            if ended() {
                return false;
            }
            if said.elapsed() >= SAY_EVERY {
                tracing::warn!(
                    volume,
                    writes = *count,
                    waited_s = started.elapsed().as_secs(),
                    "a new session of the volume waits for the writes of the one before to reach its disk"
                );
                said = std::time::Instant::now();
            }
            count = self
                .landed
                .wait_timeout(count, std::time::Duration::from_millis(100))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    #[cfg(test)]
    fn count(&self) -> usize {
        *locked(&self.count)
    }
}

/// How often a session that waits for the writes before it says so.
const SAY_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Mapped {
    /// How many of the device's queues run now, taking requests.
    pub fn rings(&self) -> usize {
        self.rings.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(super) fn ring_started(&self) {
        self.rings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn ring_stopped(&self) {
        self.rings.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Keeps the memory the vmm gave, to let go of later; says false when the
    /// vmm is gone already, and the memory is let go of at once.
    pub(super) fn hold(&self, memory: Arc<GuestMemoryMmap>) -> bool {
        let mut held = locked(&self.held);
        if held.gone {
            drop(held);
            replace(&memory);
            return false;
        }
        held.before.retain(|before| Arc::strong_count(before) > 1);
        if let Some(earlier) = held.memory.replace(memory) {
            held.before.push(earlier);
        }
        true
    }

    /// Runs `read`, which reads the machine's memory for what a request writes
    /// to the disk, while the memory is still mapped: none once it is let go,
    /// so that nothing read from memory of the storage server's own reaches
    /// the disk.
    /// A session's memory, its volume's writes counted in `landing`.
    pub fn of_volume(landing: Arc<Landing>) -> Self {
        Self {
            landing,
            ..Self::default()
        }
    }

    /// Waits, for a new session of `volume`, until the writes of the
    /// sessions before it have reached the disk, or until this session's
    /// memory is let go (its end): whether they have.
    pub(super) fn wait_landed(&self, volume: &str) -> bool {
        self.landing.wait(volume, || locked(&self.held).gone)
    }

    /// Copies a write's bytes with `copy` while the memory is mapped, and
    /// counts the write as on its way to the disk until `landed` is called:
    /// none, and not counted, once the memory is let go.
    pub(super) fn copy_for_disk<T>(&self, copy: impl FnOnce() -> T) -> Option<(T, Landed<'_>)> {
        self.while_mapped(|| {
            let landed = Landed::begin(&self.landing);
            (copy(), landed)
        })
    }

    /// What tells a request's thread that its session has ended.
    pub(super) fn ended(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.ended)
    }

    pub(super) fn while_mapped<T>(&self, read: impl FnOnce() -> T) -> Option<T> {
        let _reading = self.reading.read().unwrap_or_else(PoisonError::into_inner);
        if locked(&self.held).gone {
            return None;
        }
        Some(read())
    }

    /// Lets go of the machine's memory: what the storage server mapped of it
    /// becomes memory of its own, and the file it was mapped from is closed.
    /// It waits for a request that reads the memory for the disk to be done
    /// with it; any other request still in flight reads and writes that
    /// memory of its own, and none writes it to the disk.
    pub fn let_go(&self) {
        let _letting_go = self.reading.write().unwrap_or_else(PoisonError::into_inner);
        let memories = {
            let mut held = locked(&self.held);
            held.gone = true;
            let mut memories = std::mem::take(&mut held.before);
            memories.extend(held.memory.clone());
            memories
        };
        self.ended.store(true, std::sync::atomic::Ordering::Release);
        for memory in &memories {
            replace(memory);
        }
    }
}

fn replace(memory: &GuestMemoryMmap) {
    let null = File::open("/dev/null");
    let mut regions = 0;
    for region in memory.iter() {
        let Ok(start) = region.get_host_address(MemoryRegionAddress(0)) else {
            continue;
        };
        let Ok(len) = usize::try_from(region.len()) else {
            continue;
        };
        // SAFETY: the range is one region of a mapping that `memory` keeps mapped until it is
        // dropped, so nothing else lives there; MAP_FIXED puts private anonymous memory over it at
        // the same address, and the region's own munmap later removes that.
        let mapped = unsafe {
            libc::mmap(
                start.cast(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_FIXED | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            tracing::error!(error = %std::io::Error::last_os_error(), "cannot let go of the machine's memory");
            continue;
        }
        if let (Some(file), Ok(null)) = (region.file_offset(), null.as_ref()) {
            // SAFETY: both descriptors are open; dup2 makes the region's descriptor refer to
            // /dev/null, and the region still owns and closes it.
            unsafe { libc::dup2(null.as_raw_fd(), file.file().as_raw_fd()) };
        }
        regions += 1;
    }
    tracing::info!(regions, "the machine's memory is let go");
}

/// A write counted on its way to the disk, until it is dropped: counted as
/// it is made, so nothing between (a copy that panics) can leave it counted.
pub(super) struct Landed<'a>(&'a Landing);

impl<'a> Landed<'a> {
    fn begin(landing: &'a Landing) -> Self {
        landing.begin();
        Self(landing)
    }
}

impl Drop for Landed<'_> {
    fn drop(&mut self) {
        self.0.end();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One page of guest memory mapped from a file of `byte`s, as a vmm
    /// gives it.
    fn memory_of(byte: u8) -> Arc<GuestMemoryMmap> {
        use std::io::Write as _;
        let mut file = tempfile::tempfile().expect("a file");
        file.write_all(&[byte; 4096]).expect("the page");
        let region = vm_memory::MmapRegion::from_file(vm_memory::FileOffset::new(file, 0), 4096)
            .expect("mapped");
        let region =
            vm_memory::GuestRegionMmap::new(region, vm_memory::GuestAddress(0)).expect("a region");
        Arc::new(GuestMemoryMmap::from_regions(vec![region]).expect("the memory"))
    }

    fn first_byte(memory: &GuestMemoryMmap) -> u8 {
        use vm_memory::Bytes as _;
        memory
            .read_obj::<u8>(vm_memory::GuestAddress(0))
            .expect("a read")
    }

    /// A memory table given again while a request of a ring on the one
    /// before is still in flight: when the session ends, the memory that
    /// request holds is let go too, as the newest is, and reads as the
    /// storage server's own from then on.
    #[test]
    fn every_memory_a_request_may_still_hold_is_let_go_at_the_end() {
        let mapped = Mapped::default();
        let before = memory_of(0xab);
        assert!(mapped.hold(Arc::clone(&before)));
        let in_flight = Arc::clone(&before);
        drop(before);
        let newest = memory_of(0xcd);
        assert!(mapped.hold(Arc::clone(&newest)));
        assert_eq!(first_byte(&in_flight), 0xab, "the machine's memory");
        mapped.let_go();
        assert_eq!(
            first_byte(&in_flight),
            0,
            "the memory a request still held is let go"
        );
        assert_eq!(first_byte(&newest), 0, "and the newest");
    }

    #[test]
    fn a_copy_that_panics_leaves_nothing_counted() {
        let mapped = Mapped::default();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            mapped.copy_for_disk(|| panic!("the copy breaks"));
        }));
        assert!(panicked.is_err());
        assert_eq!(mapped.landing.count(), 0);
    }

    #[test]
    fn a_wait_for_the_writes_before_ends_with_its_own_session() {
        let mapped = Mapped::default();
        let held = mapped.copy_for_disk(|| ()).expect("mapped");
        let waiting = Arc::new(Mapped::of_volume(Arc::clone(&mapped.landing)));
        let thread = std::thread::spawn({
            let waiting = Arc::clone(&waiting);
            move || waiting.wait_landed("v")
        });
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(
            !thread.is_finished(),
            "it waits while a write is on its way"
        );
        waiting.let_go();
        assert!(
            !thread.join().unwrap(),
            "its session's end ends it, unlanded"
        );
        drop(held);
        assert!(Mapped::of_volume(Arc::clone(&mapped.landing)).wait_landed("v"));
    }
}
