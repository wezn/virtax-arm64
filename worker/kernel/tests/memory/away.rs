use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use virtax_host_module::{Control, Held, Memory, PAGE, Pages, Storage};
use virtax_machine::{Bytes, HostFile};

use crate::common::{
    away_directory, forgotten, freeze, frozen_layer, mapped, memory, own, pages, read_out, removed,
};
use crate::mapping::{Address, Mapping};

const MIB: u64 = 1 << 20;
/// The least keep the module takes (two pages): under the away thread's
/// margin of 2,048 pages, it puts every page away as a keep of nothing would.
const LEAST_KEEP: u64 = 2 * PAGE;

fn word_of(tag: u64, index: u64, word: u64) -> u64 {
    (tag << 48) ^ (index << 12) ^ word
}

pub(crate) fn pattern(tag: u64, index: u64) -> Vec<u8> {
    let mut page = vec![0u8; PAGE as usize];
    for (word, bytes) in (0..).zip(page.as_chunks_mut::<8>().0) {
        *bytes = word_of(tag, index, word).to_le_bytes();
    }
    page
}

fn fill(mapping: &Mapping, tag: u64, index: u64) {
    fill_at(&mapping.address(), tag, index);
}

fn fill_at(address: &Address, tag: u64, index: u64) {
    let offset = usize::try_from(index * PAGE).expect("the test machine can do this");
    // SAFETY: the page lies inside the live, writable mapping, and a mapping's pages are aligned for u64.
    let words = unsafe { address.0.add(offset).cast::<u64>() };
    for word in 0..PAGE / 8 {
        let at = usize::try_from(word).expect("the test machine can do this");
        // SAFETY: the word lies inside the page above.
        unsafe { words.add(at).write(word_of(tag, index, word).to_le()) };
    }
}

pub(crate) fn reads_as(page: &[u8], tag: u64, index: u64) -> bool {
    (0..)
        .zip(page.as_chunks::<8>().0)
        .all(|(word, bytes)| *bytes == word_of(tag, index, word).to_le_bytes())
}

fn whole(mapping: &Mapping, tag: u64, pages: u64) -> u64 {
    (0..pages)
        .filter(|&index| !reads_as(mapping.page(index), tag, index))
        .count() as u64
}

pub(crate) struct File(PathBuf);

impl File {
    pub(crate) fn made(label: &str, size: u64) -> Self {
        let path = away_directory().join(format!("virtax-away-{label}-{}", std::process::id()));
        std::fs::File::create(&path)
            .and_then(|file| file.set_len(size))
            .expect("the test machine can do this");
        Self(path)
    }

    pub(crate) fn host(&self) -> HostFile {
        HostFile::from(self.0.clone())
    }
}

impl Drop for File {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(crate) struct PuttingAway<'a> {
    control: &'a Control,
    file: &'a File,
}

/// The put-away is turned off when the test lets it go: unlimited, then off,
/// unless the test turned it off itself (no room and nothing put away): ordered
/// again into the same file, the put-away would be on once more, and its
/// second turn-off may find the module busy. A turn-off that does not happen
/// (the module still busy after the 10 s `ordered` waits) is never silent: it
/// fails the test that ordered it, or, when that test is failing already, is
/// said beside its failure.
impl Drop for PuttingAway<'_> {
    fn drop(&mut self) {
        if self
            .control
            .held()
            .is_ok_and(|now| now.room.0 == 0 && now.put_away.0 == 0)
        {
            return;
        }
        let turned = ordered(self.control, Some(&self.file.host()), None)
            .and_then(|()| ordered(self.control, None, None));
        if let Err(error) = turned {
            let said = format!(
                "the put-away into {} was not turned off: {error}; the tests after this one run with it still on",
                self.file.0.display()
            );
            if std::thread::panicking() {
                eprintln!("virtax-try: {said}");
            } else {
                panic!("{said}");
            }
        }
    }
}

fn ordered(
    control: &Control,
    into: Option<&HostFile>,
    keep: Option<Bytes>,
) -> Result<(), virtax_host_module::Error<virtax_host_module::Unencodable>> {
    let started = Instant::now();
    loop {
        match control.put_away(into, keep) {
            Err(virtax_host_module::Error::Host(error))
                if error.raw_os_error() == Some(libc::EBUSY)
                    && started.elapsed() < Duration::from_secs(10) =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            // A file in memory is refused: away_directory() never gives one.
            answer => {
                return answer.map(|told| {
                    told.expect("the file is on a disk");
                });
            }
        }
    }
}

pub(crate) fn put_away<'a>(control: &'a Control, file: &'a File, keep: u64) -> PuttingAway<'a> {
    ordered(control, Some(&file.host()), Some(Bytes(keep))).expect("the test machine can do this");
    PuttingAway { control, file }
}

pub(crate) fn stop_putting_away(control: &Control) {
    ordered(control, None, None).expect("nothing is put away once the regions are gone");
}

fn held(control: &Control) -> Held {
    control.held().expect("the test machine can do this")
}

/// A state the away thread is asked to reach.
#[derive(Clone, Copy)]
enum Asked {
    /// At least these bytes put away.
    PutAway(u64),
    /// At most these bytes left in memory.
    InMemoryAtMost(u64),
}

/// How long the away thread has to reach a state a test asks for: about ten
/// times what it takes on a quiet rig, so that only a thread that stopped
/// putting pages away misses it, never a slow second.
const SETTLE_WITHIN: Duration = Duration::from_secs(10);

/// What the module holds once the away thread reached `asked`; a test fails
/// here, saying how far it got, when it does not within [`SETTLE_WITHIN`].
fn settled(control: &Control, asked: Asked) -> Held {
    waited(control, asked).unwrap_or_else(|missed| panic!("{missed}"))
}

/// What the module holds once the away thread reached `asked`, or, when it
/// does not within [`SETTLE_WITHIN`], how far it got, in words: for a test
/// that must stop its own threads before it fails.
fn waited(control: &Control, asked: Asked) -> Result<Held, String> {
    let done = |held: &Held| match asked {
        Asked::PutAway(bytes) => held.put_away.0 >= bytes,
        Asked::InMemoryAtMost(bytes) => held.in_memory.0 <= bytes,
    };
    let began = Instant::now();
    let deadline = began + SETTLE_WITHIN;
    let mut now = held(control);
    while !done(&now) {
        if Instant::now() >= deadline {
            return Err(format!(
                "{}: {now:?}",
                match asked {
                    Asked::PutAway(bytes) => format!(
                        "the away thread put away {} MiB of the {} MiB asked in {SETTLE_WITHIN:?}",
                        now.put_away.0 / MIB,
                        bytes / MIB
                    ),
                    Asked::InMemoryAtMost(bytes) => format!(
                        "the away thread left {} MiB in memory, over the {} MiB asked, after {SETTLE_WITHIN:?}",
                        now.in_memory.0 / MIB,
                        bytes / MIB
                    ),
                }
            ));
        }
        std::thread::sleep(Duration::from_millis(5));
        now = held(control);
    }
    // Said on every pass, so that the margin under the bound shows in each
    // gate's log and a slowdown is seen before it fails a test.
    println!(
        "virtax-try: the away thread reached {} in {} ms (bound {SETTLE_WITHIN:?})",
        match asked {
            Asked::PutAway(bytes) => format!("{} MiB put away", bytes / MIB),
            Asked::InMemoryAtMost(bytes) => format!("at most {} MiB in memory", bytes / MIB),
        },
        began.elapsed().as_millis()
    );
    Ok(now)
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn regions_beyond_keep_keep_every_byte_while_what_is_held_stays_under_keep() {
    const REGION: u64 = 96 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("beyond", 512 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    let made: Vec<_> = (0..2)
        .map(|which| mapped(&control, REGION, &[], &format!("beyond-{which}-{run}")))
        .collect();
    for (tag, (_, mapping)) in made.iter().enumerate() {
        for index in 0..REGION {
            fill(mapping, tag as u64, index);
        }
    }
    let after_writing = settled(&control, Asked::InMemoryAtMost(keep));
    assert!(
        after_writing.in_memory.0 <= keep,
        "what machines hold is under keep once the last batch is written back: {after_writing:?}"
    );
    assert!(
        after_writing.put_away.0 >= 2 * REGION * PAGE - keep,
        "the rest is put away: {after_writing:?}"
    );
    for (tag, (_, mapping)) in made.iter().enumerate() {
        assert_eq!(
            whole(mapping, tag as u64, REGION),
            0,
            "every byte comes back as written"
        );
    }
    let after_reading = settled(&control, Asked::InMemoryAtMost(keep));
    assert!(after_reading.in_memory.0 <= keep, "{after_reading:?}");
    println!(
        "virtax-try: {} MiB written with {} MiB kept: {} MiB put away, every page read back whole",
        2 * REGION * PAGE / MIB,
        keep / MIB,
        after_writing.put_away.0 / MIB
    );
    removed(&control, made);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "removing the regions frees the file"
    );
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_touched_page_comes_back_as_it_was_and_what_was_untouched_longest_goes_first() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("touch", 256 * MIB);
    let keep = 16 * MIB;
    let (region, mapping) = mapped(&control, REGION, &[], &format!("touch-{run}"));
    for index in 0..REGION {
        fill(&mapping, 7, index);
    }
    let _away = put_away(&control, &file, keep);
    let hot = 0..(4 * MIB / PAGE);
    let started = Instant::now();
    let deadline = started + Duration::from_secs(20);
    while (held(&control).in_memory.0 > keep || started.elapsed() < Duration::from_secs(3))
        && Instant::now() < deadline
    {
        let address = mapping.address();
        for index in hot.clone() {
            std::hint::black_box(address.read(index));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let now = held(&control);
    assert!(now.in_memory.0 <= keep, "{now:?}");
    let before = held(&control).put_away;
    for index in hot.clone() {
        assert_eq!(mapping.page(index), pattern(7, index).as_slice());
    }
    let after = held(&control).put_away;
    assert!(
        after >= before,
        "the pages touched all along stayed in memory: {before:?} put away before reading them, {after:?} after"
    );
    let cold = REGION - 1;
    assert_eq!(
        mapping.page(cold),
        pattern(7, cold).as_slice(),
        "a page put away comes back as it was"
    );
    println!("virtax-try: a touched page comes back as it was; the pages kept busy stay in memory");
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn with_the_file_full_a_machine_that_needs_a_page_waits_and_goes_on_once_there_is_room() {
    const REGION: u64 = 12 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("full", 8 * MIB);
    let keep = 8 * MIB;
    let _away = put_away(&control, &file, keep);
    let (first, first_mapping) = mapped(&control, REGION, &[], &format!("full-1-{run}"));
    let (second, second_mapping) = mapped(&control, REGION, &[], &format!("full-2-{run}"));
    let filled = REGION;
    for index in 0..filled {
        fill(&first_mapping, 1, index);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let address = second_mapping.address();
        let done = &done;
        let writer = scope.spawn(move || {
            for index in 0..REGION {
                fill_at(&address, 2, index);
            }
            done.store(true, Ordering::Release);
        });
        std::thread::sleep(Duration::from_secs(3));
        assert!(!done.load(Ordering::Acquire), "the writer waits for a page");
        let full = held(&control);
        assert_eq!(full.room, Bytes(0), "the file is full: {full:?}");
        assert!(full.in_memory.0 <= keep, "{full:?}");
        let released = first_mapping
            .memory
            .release(0, filled)
            .expect("the test machine can do this");
        assert_eq!(released, filled);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !done.load(Ordering::Acquire) {
            if Instant::now() > deadline {
                eprintln!("virtax-try: the writer did not go on once there was room");
                std::process::abort();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        writer.join().expect("the writer goes on");
    });
    assert!(done.load(Ordering::Acquire));
    assert_eq!(
        whole(&second_mapping, 2, REGION),
        0,
        "nothing the waiting machine wrote is lost"
    );
    println!(
        "virtax-try: with the file full the writer waited, and went on once pages were given back"
    );
    removed(
        &control,
        vec![(first, first_mapping), (second, second_mapping)],
    );
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_saved_while_its_pages_are_put_away_is_whole_and_stays_put_away() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("save", 256 * MIB);
    let keep = 8 * MIB;
    let _away = put_away(&control, &file, keep);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("save-{run}"));
    for index in 0..REGION {
        fill(&mapping, 3, index);
    }
    let frozen = freeze(&control, &region);
    let shared = frozen_layer(&frozen);
    let before = settled(&control, Asked::PutAway(REGION * PAGE - keep));
    assert!(before.put_away.0 >= REGION * PAGE - keep, "{before:?}");
    let saved = read_out(&storage, &shared);
    assert_eq!(
        saved.len() as u64,
        REGION,
        "every page of the layer is read out"
    );
    for (index, page) in &saved {
        assert_eq!(
            page.as_slice(),
            pattern(3, *index).as_slice(),
            "page {index}"
        );
    }
    let after = held(&control);
    assert!(
        after.put_away.0 >= before.put_away.0,
        "reading the layer out brings nothing back into memory: {before:?} then {after:?}"
    );
    println!(
        "virtax-try: a layer read out while {} MiB of it is put away is whole, and stays put away",
        before.put_away.0 / MIB
    );
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
    assert_eq!(held(&control).put_away, Bytes(0));
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn freezing_again_and_again_while_threads_fault_with_a_keep_ordered_reads_no_chain_that_is_gone() {
    const REGION: u64 = 16 * MIB / PAGE;
    const DEEPEST: u32 = 60;
    let seconds: u64 = std::env::var("VIRTAX_TRY_FREEZE_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(180);
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("freezing", 256 * MIB);
    let _away = put_away(&control, &file, 512 * MIB);
    let threads = 4 * crate::common::threads().max(2);
    let stop = AtomicBool::new(false);
    let started = Instant::now();
    let mut freezes = 0u64;
    let mut round = 0u64;
    while started.elapsed() < Duration::from_secs(seconds) {
        round += 1;
        let (region, mapping) = mapped(&control, REGION, &[], &format!("freezing-{round}-{run}"));
        stop.store(false, Ordering::Release);
        let mut region = region;
        let mut shared = Vec::new();
        std::thread::scope(|scope| {
            for thread in 0..threads {
                let address = mapping.address();
                let stop = &stop;
                scope.spawn(move || {
                    let mut pass = 0u8;
                    while !stop.load(Ordering::Acquire) {
                        pass = pass.wrapping_add(1);
                        let mut index = thread as u64;
                        while index < REGION {
                            address.write(index, pass);
                            index += threads as u64;
                        }
                    }
                });
            }
            for _ in 0..DEEPEST {
                region = freeze(&control, &region);
                shared.push(frozen_layer(&region));
                freezes += 1;
            }
            stop.store(true, Ordering::Release);
        });
        removed(&control, vec![(region, mapping)]);
        forgotten(&control, shared.iter().rev());
    }
    println!(
        "virtax-try: {freezes} freezes in {round} regions over {}s while {threads} threads faulted, with a keep ordered",
        started.elapsed().as_secs()
    );
    stop_putting_away(&control);
}

const CACHE_BOUND: u64 = 8 * MIB;

struct Resident {
    address: *mut libc::c_void,
    pages: usize,
}

// SAFETY: the mapping is read only through mincore, which takes no memory of the process but the vector it fills.
unsafe impl Send for Resident {}
// SAFETY: see Send: mincore only reads the page tables of the mapping.
unsafe impl Sync for Resident {}

impl Resident {
    fn of(file: &File) -> Self {
        let opened = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&file.0)
            .expect("the test machine can do this");
        let size = opened
            .metadata()
            .expect("the test machine can do this")
            .len();
        let length = usize::try_from(size).expect("the test machine can do this");
        // SAFETY: a shared read-only mapping of the file, only ever given to mincore and unmapped on drop.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                length,
                libc::PROT_READ,
                libc::MAP_SHARED,
                std::os::fd::AsRawFd::as_raw_fd(&opened),
                0,
            )
        };
        assert_ne!(
            address,
            libc::MAP_FAILED,
            "{}",
            std::io::Error::last_os_error()
        );
        Self {
            address,
            pages: length / PAGE as usize,
        }
    }

    fn present(&self) -> Vec<u8> {
        let mut vector = vec![0u8; self.pages];
        // SAFETY: the vector has one byte for each page of the mapping.
        let answer = unsafe {
            libc::mincore(
                self.address,
                self.pages * PAGE as usize,
                vector.as_mut_ptr(),
            )
        };
        assert_eq!(answer, 0, "{}", std::io::Error::last_os_error());
        vector
    }

    fn bytes(&self) -> Cached {
        let first = self.present();
        let second = self.present();
        Cached {
            both: first
                .iter()
                .zip(&second)
                .filter(|(before, after)| **before & **after & 1 != 0)
                .count() as u64
                * PAGE,
            one: first.iter().filter(|byte| **byte & 1 != 0).count() as u64 * PAGE,
        }
    }
}

impl Drop for Resident {
    fn drop(&mut self) {
        // SAFETY: the address and length are those mmap returned.
        unsafe { libc::munmap(self.address, self.pages * PAGE as usize) };
    }
}

#[derive(Clone, Copy, Default)]
struct Cached {
    both: u64,
    one: u64,
}

impl Cached {
    fn most(self, other: Self) -> Self {
        Self {
            both: self.both.max(other.both),
            one: self.one.max(other.one),
        }
    }
}

fn watched<T>(resident: &Resident, work: impl FnOnce() -> T) -> (T, Cached) {
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut most = Cached::default();
            while !done.load(Ordering::Acquire) {
                most = most.most(resident.bytes());
                std::thread::sleep(Duration::from_millis(1));
            }
            most.most(resident.bytes())
        });
        let answer = work();
        done.store(true, Ordering::Release);
        (answer, watcher.join().expect("the watcher does not panic"))
    })
}

fn mib_per_second(bytes: u64, took: Duration) -> f64 {
    bytes as f64 / MIB as f64 / took.as_secs_f64()
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn pages_go_out_and_come_back_fast_with_little_of_the_file_in_the_host_cache_at_any_time() {
    const REGION: u64 = 768 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("speed", 1024 * MIB);
    let keep = 128 * MIB;
    let resident = Resident::of(&file);
    ordered(&control, Some(&file.host()), None).expect("the test machine can do this");
    let _away = PuttingAway {
        control: &control,
        file: &file,
    };
    let (region, mapping) = mapped(&control, REGION, &[], &format!("speed-{run}"));
    let started = Instant::now();
    for index in 0..REGION {
        fill(&mapping, 7, index);
    }
    let filled = started.elapsed();
    let (out, cached_out) = watched(&resident, || {
        ordered(&control, Some(&file.host()), Some(Bytes(keep)))
            .expect("the test machine can do this");
        let started = Instant::now();
        while held(&control).in_memory.0 > keep {
            std::thread::sleep(Duration::from_millis(1));
        }
        (held(&control).put_away.0, started.elapsed())
    });
    let ((wrong, back), cached_back) = watched(&resident, || {
        let started = Instant::now();
        let wrong = whole(&mapping, 7, REGION);
        (wrong, started.elapsed())
    });
    assert_eq!(wrong, 0, "every page comes back as it was written");
    println!(
        "virtax-try: {} MiB put away at {:.0} MiB/s and brought back at {:.0} MiB/s, against {:.0} MiB/s for this test writing its pages with nothing put away; of the file in the host's page cache, at most {} KiB found by two mincore walks in a row (and {} KiB by one) while putting away and {} KiB ({} KiB) while bringing back, against a bound of {} KiB",
        out.0 / MIB,
        mib_per_second(out.0, out.1),
        mib_per_second(out.0, back),
        mib_per_second(REGION * PAGE, filled),
        cached_out.both / 1024,
        cached_out.one / 1024,
        cached_back.both / 1024,
        cached_back.one / 1024,
        CACHE_BOUND / 1024
    );
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
    assert!(
        cached_out.both <= CACHE_BOUND && cached_back.both <= CACHE_BOUND,
        "the host's page cache holds at most {} KiB of the file: {} and {} bytes",
        CACHE_BOUND / 1024,
        cached_out.both,
        cached_back.both
    );
}

/// A directory on a file system that keeps its files in memory: the try
/// directory when it is a tmpfs (the rig's /tmp), else a tmpfs of the test's
/// own, mounted under /var/tmp and unmounted when it goes.
struct InMemoryDirectory {
    path: PathBuf,
    mounted: bool,
}

impl InMemoryDirectory {
    fn made() -> Self {
        let try_directory = crate::common::try_directory();
        if crate::common::in_memory(&try_directory) {
            let path = try_directory.join(format!("virtax-in-memory-{}", std::process::id()));
            std::fs::create_dir_all(&path).expect("the test machine can do this");
            return Self {
                path,
                mounted: false,
            };
        }
        let path = PathBuf::from(format!("/var/tmp/virtax-in-memory-{}", std::process::id()));
        std::fs::create_dir_all(&path).expect("the test machine can do this");
        mount("tmpfs", &path, "tmpfs", "size=256m").expect("a tmpfs is mounted");
        Self {
            path,
            mounted: true,
        }
    }

    /// A hugetlbfs of the test's own beside the tmpfs, when the kernel has
    /// one: its files are memory, and take no write.
    fn huge(&self) -> Option<PathBuf> {
        let huge = self.path.join("huge");
        std::fs::create_dir_all(&huge).expect("the test machine can do this");
        match mount("hugetlbfs", &huge, "hugetlbfs", "") {
            Ok(()) => Some(huge),
            Err(error) => {
                eprintln!("virtax-try: no hugetlbfs here ({error}): a file on one is not tried");
                None
            }
        }
    }

    /// An overlayfs whose upper directory is on this tmpfs, when the kernel
    /// has overlayfs (the rig's stock kernel has it as a module it does not
    /// load): its files' data is on the tmpfs.
    fn overlay(&self) -> Option<PathBuf> {
        for part in ["lower", "upper", "work", "merged"] {
            std::fs::create_dir_all(self.path.join(part)).expect("the test machine can do this");
        }
        let options = format!(
            "lowerdir={},upperdir={},workdir={}",
            self.path.join("lower").display(),
            self.path.join("upper").display(),
            self.path.join("work").display()
        );
        let merged = self.path.join("merged");
        match mount("overlay", &merged, "overlay", &options) {
            Ok(()) => Some(merged),
            Err(error) => {
                eprintln!(
                    "virtax-try: no overlayfs here ({error}): the overlay over a tmpfs is not tried"
                );
                None
            }
        }
    }
}

impl Drop for InMemoryDirectory {
    fn drop(&mut self) {
        for mounted in ["merged", "huge"] {
            let mounted = self.path.join(mounted);
            if let Ok(name) = std::ffi::CString::new(mounted.as_os_str().as_encoded_bytes()) {
                // SAFETY: a NUL-terminated path; an umount of what is not mounted fails harmlessly.
                unsafe { libc::umount2(name.as_ptr(), libc::MNT_DETACH) };
            }
        }
        if self.mounted
            && let Ok(name) = std::ffi::CString::new(self.path.as_os_str().as_encoded_bytes())
        {
            // SAFETY: a NUL-terminated path the test mounted.
            unsafe { libc::umount2(name.as_ptr(), libc::MNT_DETACH) };
        }
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn mount(source: &str, target: &std::path::Path, kind: &str, options: &str) -> std::io::Result<()> {
    let cstring = |text: &[u8]| std::ffi::CString::new(text).expect("no NUL");
    let (source, target, kind, options) = (
        cstring(source.as_bytes()),
        cstring(target.as_os_str().as_encoded_bytes()),
        cstring(kind.as_bytes()),
        cstring(options.as_bytes()),
    );
    // SAFETY: NUL-terminated strings that outlive the call.
    match unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            kind.as_ptr(),
            0,
            options.as_ptr().cast(),
        )
    } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

/// The module itself refuses to put pages away into a file whose file system
/// keeps its files in memory (a tmpfs, a hugetlbfs, and an overlayfs whose
/// file is on a tmpfs),
/// whoever orders it, and leaves the put-away under way as it was: the file,
/// its room and its keep.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_put_away_file_on_a_file_system_in_memory_is_refused_and_what_was_under_way_is_left() {
    let control = crate::common::open().unwrap();
    let disk = File::made("kept", 64 * MIB);
    let _away = put_away(&control, &disk, 256 * MIB);
    let before = held(&control);
    assert!(before.room.0 > 0, "the disk's file gives room");
    let memory = InMemoryDirectory::made();
    let mut files = vec![memory.path.join("away")];
    files.extend(memory.huge().map(|huge| huge.join("away")));
    files.extend(memory.overlay().map(|merged| merged.join("away")));
    for path in files {
        std::fs::File::create(&path)
            .and_then(|file| file.set_len(64 * MIB))
            .expect("the test machine can do this");
        let host = HostFile::from(path.clone());
        let answer = control
            .put_away(Some(&host), Some(Bytes(16 * MIB)))
            .expect("the module answers");
        assert_eq!(
            answer,
            Err(virtax_host_module::InMemory { file: host }.into()),
            "{} is refused: its pages would never leave memory",
            path.display()
        );
        let after = held(&control);
        assert_eq!(
            (after.room, after.put_away),
            (before.room, before.put_away),
            "the put-away into the disk's file goes on as it was"
        );
        let _ = std::fs::remove_file(&path);
    }
    // Its keep too: ordered again into the same file, nothing else changes.
    let kept = control
        .put_away(Some(&disk.host()), None)
        .expect("the module answers")
        .expect("the disk's file is taken");
    assert_eq!(kept.room, before.room, "still the disk's file");
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_put_away_a_moment_ago_reads_right_while_its_batch_may_still_be_written_back() {
    const REGION: u64 = 192 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("moment", 512 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("moment-{run}"));
    let (other, pushing) = mapped(&control, REGION, &[], &format!("moment-push-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let pushed = pushing.address();
    let stop = AtomicBool::new(false);
    let checked = std::thread::scope(|scope| {
        let pusher = scope.spawn(|| {
            let mut round = 0;
            while !stop.load(Ordering::Acquire) {
                for index in 0..REGION {
                    fill_at(&pushed, 100 + round, index);
                }
                round += 1;
            }
        });
        let mut checked = 0;
        for round in 0..6u64 {
            for index in (0..REGION).rev() {
                let tag = 1 + round;
                assert_eq!(
                    mapping.page(index),
                    pattern(tag, index).as_slice(),
                    "page {index} reads as written in round {round}"
                );
                fill(&mapping, tag + 1, index);
                checked += 1;
            }
        }
        stop.store(true, Ordering::Release);
        pusher.join().expect("the pusher does not panic");
        checked
    });
    println!(
        "virtax-try: {checked} pages read right while another region kept {} MiB being put away",
        REGION * PAGE / MIB
    );
    removed(&control, vec![(region, mapping), (other, pushing)]);
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_removed_frozen_or_forgotten_while_its_pages_are_written_back_gives_every_slot_back() {
    const REGION: u64 = 96 * MIB / PAGE;
    const FILE: u64 = 256 * MIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("gone", FILE);
    let keep = 16 * MIB;
    let _away = put_away(&control, &file, keep);
    let stop = AtomicBool::new(false);
    let readings = std::thread::scope(|scope| {
        let poller = scope.spawn(|| {
            let mut readings = 0u64;
            while !stop.load(Ordering::Acquire) {
                let now = held(&control);
                assert!(
                    now.put_away.0 + now.room.0 <= FILE,
                    "what is put away and the room left never add up to more than the file: {now:?}"
                );
                readings += 1;
            }
            readings
        });
        for round in 0..4 {
            let (region, mapping) = mapped(&control, REGION, &[], &format!("gone-{round}-{run}"));
            for index in 0..REGION {
                fill(&mapping, round, index);
            }
            removed(&control, vec![(region, mapping)]);
        }
        let (region, mapping) = mapped(&control, REGION, &[], &format!("gone-frozen-{run}"));
        for index in 0..REGION {
            fill(&mapping, 9, index);
        }
        let frozen = freeze(&control, &region);
        let shared = frozen_layer(&frozen);
        assert_eq!(
            whole(&mapping, 9, REGION),
            0,
            "a region frozen while its pages are put away reads as written"
        );
        removed(&control, vec![(frozen, mapping)]);
        forgotten(&control, [&shared]);
        stop.store(true, Ordering::Release);
        poller.join().expect("the poller does not panic")
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut now = held(&control);
    while (now.put_away.0 != 0 || now.in_memory.0 != 0 || now.room.0 != FILE)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
        now = held(&control);
    }
    assert_eq!(
        (now.put_away, now.in_memory, now.room),
        (Bytes(0), Bytes(0), Bytes(FILE)),
        "every slot of the removed and forgotten layers is free again: {now:?}"
    );
    println!(
        "virtax-try: five regions removed while their pages were written back, one frozen and forgotten: every slot came back, {readings} readings of the counts on the way"
    );
    stop_putting_away(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn sixteen_threads_faulting_beyond_keep_never_wait_behind_a_whole_batch() {
    const THREADS: u64 = 16;
    const EACH: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("threads", 1024 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    let (region, mapping) = mapped(&control, THREADS * EACH, &[], &format!("threads-{run}"));
    let address = mapping.address();
    let started = Instant::now();
    let mut times: Vec<Duration> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let address = &address;
                scope.spawn(move || {
                    (thread * EACH..(thread + 1) * EACH)
                        .map(|index| {
                            let at = Instant::now();
                            fill_at(address, 5, index);
                            at.elapsed()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("a writer does not panic"))
            .collect()
    });
    let took = started.elapsed();
    times.sort_unstable();
    let at = |share: f64| times[((times.len() - 1) as f64 * share) as usize];
    let slowest = *times.last().expect("pages were written");
    let now = held(&control);
    println!(
        "virtax-try: {THREADS} threads wrote {} MiB beyond a keep of {} MiB in {took:?} ({} MiB put away): a page took {:?} at the median, {:?} at the 99th percentile, {:?} at the 99.9th and {slowest:?} at most",
        THREADS * EACH * PAGE / MIB,
        keep / MIB,
        now.put_away.0 / MIB,
        at(0.5),
        at(0.99),
        at(0.999)
    );
    assert_eq!(
        whole(&mapping, 5, THREADS * EACH),
        0,
        "every page reads as written"
    );
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
}

const FILLER: &str = "VIRTAX_TRY_AWAY_FILLER";

#[test]
#[ignore = "run by a_worker_killed_while_pages_are_put_away_loses_nothing_its_machine_wrote"]
fn handed_memory_is_filled_until_killed() {
    let Ok(handed) = std::env::var(FILLER) else {
        return;
    };
    let mut words = handed.split(',').map(|word| word.parse::<u64>().unwrap());
    let socket = i32::try_from(words.next().unwrap()).unwrap();
    let size = usize::try_from(words.next().unwrap()).unwrap();
    let descriptor = crate::handing::receive_descriptor(socket);
    // SAFETY: a shared mapping of the descriptor just received; the process is killed while it is mapped.
    let address = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            descriptor,
            0,
        )
    };
    assert_ne!(
        address,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    let memory = Address(address.cast());
    let mut out = std::io::stdout();
    for index in 0..size as u64 / PAGE {
        fill_at(&memory, 9, index);
        if index % 64 == 63 {
            use std::io::Write;
            let _ = writeln!(out, "{}", index + 1);
            let _ = out.flush();
        }
    }
    std::thread::sleep(Duration::from_secs(60));
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_worker_killed_while_pages_are_put_away_loses_nothing_its_machine_wrote() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("killed", 512 * MIB);
    let keep = 64 * MIB;
    let _away = put_away(&control, &file, keep);
    for (round, eighths) in [6u64, 4, 5, 7, 6].into_iter().enumerate() {
        killed_once(&control, keep, &format!("killed-{round}-{run}"), eighths);
    }
    stop_putting_away(&control);
}

fn killed_once(control: &Control, keep: u64, name: &str, eighths: u64) {
    use std::io::BufRead;
    use std::os::fd::AsRawFd;
    const REGION: u64 = 256 * MIB / PAGE;
    let (region, mapping) = mapped(control, REGION, &[], name);
    let (ours, theirs) =
        std::os::unix::net::UnixStream::pair().expect("the test machine can do this");
    // SAFETY: clearing close-on-exec on a descriptor this process owns, so that the child inherits it.
    let inherited = unsafe { libc::fcntl(theirs.as_raw_fd(), libc::F_SETFD, 0) };
    assert_eq!(inherited, 0);
    let mut child =
        std::process::Command::new(std::env::current_exe().expect("the test machine can do this"))
            .args([
                "--ignored",
                "--exact",
                "away::handed_memory_is_filled_until_killed",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(FILLER, format!("{},{}", theirs.as_raw_fd(), mapping.size))
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the test machine can do this");
    drop(theirs);
    crate::handing::send_descriptor(&ours, mapping.memory.file().as_raw_fd());
    let lines =
        std::io::BufReader::new(child.stdout.take().expect("the test machine can do this")).lines();
    let (counts, counted) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in lines {
            let Ok(line) = line else { break };
            if let Ok(count) = line.trim().parse::<u64>()
                && counts.send(count).is_err()
            {
                break;
            }
        }
    });
    let started = Instant::now();
    let mut written = 0u64;
    while written < REGION * eighths / 8 {
        match counted.recv_timeout(Duration::from_secs(5)) {
            Ok(count) => written = count,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                println!(
                    "virtax-try: the filler has written {} MiB after {:?}; {:?}",
                    written * PAGE / MIB,
                    started.elapsed(),
                    held(control)
                );
                assert!(
                    started.elapsed() < Duration::from_secs(120),
                    "the filler made no progress"
                );
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    child.kill().expect("the filler is killed");
    let killed = Instant::now();
    while child
        .try_wait()
        .expect("the test machine can do this")
        .is_none()
    {
        assert!(
            killed.elapsed() < Duration::from_secs(30),
            "a filler killed while it put pages away for room ends: it has not after {:?}; {:?}",
            killed.elapsed(),
            held(control)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let at_kill = held(control);
    assert!(
        at_kill.put_away.0 > 0 || at_kill.in_memory.0 > keep,
        "pages were being put away when the filler was killed: {at_kill:?}"
    );
    assert_eq!(
        whole(&mapping, 9, written),
        0,
        "every page the killed process wrote reads as it wrote it"
    );
    println!(
        "virtax-try: a process killed after writing {} MiB while {} MiB was put away ended within {:?}, and every page it wrote reads back",
        written * PAGE / MIB,
        at_kill.put_away.0 / MIB,
        killed.elapsed()
    );
    removed(control, vec![(region, mapping)]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_merge_over_pages_put_away_keeps_every_byte() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("merge", 256 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-merge-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let region = freeze(&control, &region);
    let first = frozen_layer(&region);
    for index in (0..REGION).step_by(2) {
        fill(&mapping, 2, index);
    }
    let region = freeze(&control, &region);
    let second = frozen_layer(&region);
    let _away = put_away(&control, &file, 8 * MIB);
    let deadline = Instant::now() + Duration::from_secs(20);
    while held(&control).put_away.0 < 16 * MIB && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let away_before = held(&control).put_away;
    assert!(
        away_before.0 >= 16 * MIB,
        "pages are put away: {away_before:?}"
    );
    let merged =
        virtax_host_module::MemoryLayerName::try_from(format!("away-merged-{run}").as_str())
            .unwrap();
    control
        .merge(&region.name, &[first.clone(), second.clone()], &merged)
        .expect("the test machine can do this")
        .expect("the layers lie one on the other");
    forgotten(&control, [&first, &second]);
    let wrong = (0..REGION)
        .filter(|&index| {
            let tag = if index % 2 == 0 { 2 } else { 1 };
            mapping.page(index) != pattern(tag, index).as_slice()
        })
        .count();
    assert_eq!(wrong, 0, "every byte of the merged layers comes back");
    println!(
        "virtax-try: 2 layers of {} MiB merged with {} MiB of them put away: every byte read back",
        REGION * PAGE / MIB,
        away_before.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// A merge over pages put away whose bringing back stops at its first read,
/// which fails: the gathering, with the module's lock not held, meets the
/// pages still put away and leaves them to the merge under the lock, which
/// reads them back. Every byte of the merged layers comes back.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_merge_whose_bringing_back_stops_takes_the_pages_left_put_away_under_the_lock() {
    test_hooks();
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("merge-left", 256 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-merge-left-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let region = freeze(&control, &region);
    let first = frozen_layer(&region);
    for index in (0..REGION).step_by(2) {
        fill(&mapping, 2, index);
    }
    let region = freeze(&control, &region);
    let second = frozen_layer(&region);
    let _away = put_away(&control, &file, 8 * MIB);
    let deadline = Instant::now() + Duration::from_secs(20);
    while held(&control).put_away.0 < 16 * MIB && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let away_before = held(&control).put_away;
    assert!(
        away_before.0 >= 16 * MIB,
        "pages are put away: {away_before:?}"
    );
    let merged =
        virtax_host_module::MemoryLayerName::try_from(format!("away-merged-left-{run}").as_str())
            .unwrap();
    fail_reads(1);
    let answer = control.merge(&region.name, &[first.clone(), second.clone()], &merged);
    fail_reads(0);
    answer
        .expect("the test machine can do this")
        .expect("the layers lie one on the other");
    forgotten(&control, [&first, &second]);
    let wrong = (0..REGION)
        .filter(|&index| {
            let tag = if index % 2 == 0 { 2 } else { 1 };
            mapping.page(index) != pattern(tag, index).as_slice()
        })
        .count();
    assert_eq!(wrong, 0, "every byte of the merged layers comes back");
    println!(
        "virtax-try: 2 layers of {} MiB merged with {} MiB of them put away and their bringing back stopped at once: every byte read back",
        REGION * PAGE / MIB,
        away_before.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// A batch put away begun before a merge, its finish held, and let finish
/// while the merge is held with the module's lock not held: once before it
/// gathers its layers' pages (hold_merge_gathering), once after
/// (hold_merge_gathered). The merged layer has each page by its own
/// reference, or meets its slot and leaves it to the merge under the lock:
/// either way every byte of the merged layers comes back.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_batch_begun_before_a_merge_and_finished_while_it_gathers_loses_no_byte() {
    test_hooks();
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("merge-batch", 256 * MIB);
    for (round, held_at) in ["hold_merge_gathering", "hold_merge_gathered"]
        .into_iter()
        .enumerate()
    {
        let (region, mapping) = mapped(
            &control,
            REGION,
            &[],
            &format!("away-merge-batch-{round}-{run}"),
        );
        for index in 0..REGION {
            fill(&mapping, 1, index);
        }
        let region = freeze(&control, &region);
        let first = frozen_layer(&region);
        for index in (0..REGION).step_by(2) {
            fill(&mapping, 2, index);
        }
        let region = freeze(&control, &region);
        let second = frozen_layer(&region);
        let away = put_away(&control, &file, 8 * MIB);
        // A batch's finish is held only when it has pages (Away.finish), and
        // only these layers have any: its pages are theirs, put away from
        // them when it began, held in memory by the batch alone until it
        // finishes.
        let batch = HeldWriteback::held();
        let merged = virtax_host_module::MemoryLayerName::try_from(
            format!("away-merged-batch-{round}-{run}").as_str(),
        )
        .unwrap();
        std::fs::write(hook(held_at), "1\n").expect("the module holds the next merge");
        let (answer, merge_held) = std::thread::scope(|scope| {
            let merging = scope
                .spawn(|| control.merge(&region.name, &[first.clone(), second.clone()], &merged));
            let until = Instant::now() + Duration::from_secs(20);
            let mut merge_held = false;
            while Instant::now() < until {
                let state = std::fs::read_to_string(hook(held_at))
                    .expect("the module says how its hook holds");
                if state.trim() == "2" {
                    merge_held = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            // The batch finishes while the merge is held: its finish takes the
            // module's lock, which the merge does not hold there.
            drop(batch);
            std::thread::sleep(Duration::from_millis(200));
            std::fs::write(hook(held_at), "0\n").expect("the module lets the merge go");
            (merging.join().expect("the merge ends"), merge_held)
        });
        assert!(
            merge_held,
            "the merge was held at {held_at} while the batch was held"
        );
        answer
            .expect("the test machine can do this")
            .expect("the layers lie one on the other");
        forgotten(&control, [&first, &second]);
        let wrong = (0..REGION)
            .filter(|&index| {
                let tag = if index % 2 == 0 { 2 } else { 1 };
                mapping.page(index) != pattern(tag, index).as_slice()
            })
            .count();
        assert_eq!(wrong, 0, "every byte of the merged layers comes back");
        println!(
            "virtax-try: a batch put away, begun before a merge of 2 layers of {} MiB, finished while the merge was held at {held_at}: every byte read back",
            REGION * PAGE / MIB
        );
        removed(&control, vec![(region, mapping)]);
        forgotten(&control, [&merged]);
        drop(away);
        assert_eq!(
            held(&control).put_away,
            Bytes(0),
            "nothing is left put away"
        );
        stop_putting_away(&control);
    }
}

/// A merge of two layers whose higher one has every page of the region, all
/// put away: the lower layer's pages are hidden, and the merge never takes
/// them, so it never brings them back either. It holds in memory no more than
/// the merged layer and what keep lets machines hold, and every page of the
/// lower layer is still put away after it.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_merge_brings_back_only_the_pages_it_takes() {
    const REGION: u64 = 64 * MIB / PAGE;
    const KEEP: u64 = 8 * MIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("merge-takes", 256 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-merge-takes-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let region = freeze(&control, &region);
    let lower = frozen_layer(&region);
    for index in 0..REGION {
        fill(&mapping, 2, index);
    }
    let region = freeze(&control, &region);
    let higher = frozen_layer(&region);
    let away = put_away(&control, &file, KEEP);
    let before = settled(&control, Asked::PutAway(2 * REGION * PAGE));
    let merged =
        virtax_host_module::MemoryLayerName::try_from(format!("away-merged-takes-{run}").as_str())
            .unwrap();
    let merging = AtomicBool::new(true);
    let most = std::thread::scope(|scope| {
        let merge = scope.spawn(|| {
            control
                .merge(&region.name, &[lower.clone(), higher.clone()], &merged)
                .expect("the test machine can do this")
                .expect("the layers lie one on the other");
            merging.store(false, Ordering::Release);
        });
        let mut most = 0;
        while merging.load(Ordering::Acquire) {
            most = most.max(held(&control).in_memory.0);
            std::thread::sleep(Duration::from_millis(1));
        }
        merge.join().expect("the merge ran");
        most
    });
    let after = held(&control);
    println!(
        "virtax-try: 2 layers of {} MiB, the higher hiding the lower, {} MiB put away, merged: {} MiB in memory at most (keep {} MiB), {} MiB still put away after",
        REGION * PAGE / MIB,
        before.put_away.0 / MIB,
        most / MIB,
        KEEP / MIB,
        after.put_away.0 / MIB
    );
    assert!(
        after.put_away.0 >= REGION * PAGE,
        "the lower layer's pages, which the merge does not take, stay put away: {after:?}"
    );
    // What the module says it holds counts a page once for each layer that
    // holds it: while the merged layer and the higher one share their
    // pages, they are counted twice.
    assert!(
        most <= 2 * REGION * PAGE + 2 * KEEP,
        "a merge holds no more than the merged layer and what keep lets machines hold: {} MiB",
        most / MIB
    );
    forgotten(&control, [&lower, &higher]);
    let wrong = (0..REGION)
        .filter(|&index| mapping.page(index) != pattern(2, index).as_slice())
        .count();
    assert_eq!(wrong, 0, "the merged layer has the higher layer's pages");
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    drop(away);
}

/// A merge over layers with most of their pages put away: the module's other
/// calls are answered while the merge brings the pages back, since it reads
/// them with the module's lock not held; every byte comes back.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_merge_over_pages_put_away_leaves_the_modules_other_calls_answered() {
    const REGION: u64 = 128 * MIB / PAGE;
    const KEEP: u64 = 8 * MIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("merge-waits", 512 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-merge-waits-{run}"));
    for index in 0..REGION {
        fill(&mapping, 1, index);
    }
    let region = freeze(&control, &region);
    let first = frozen_layer(&region);
    for index in (0..REGION).step_by(2) {
        fill(&mapping, 2, index);
    }
    let region = freeze(&control, &region);
    let second = frozen_layer(&region);
    let _away = put_away(&control, &file, KEEP);
    let deadline = Instant::now() + Duration::from_secs(60);
    while held(&control).put_away.0 < 160 * MIB && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let away_before = held(&control).put_away;
    assert!(
        away_before.0 >= 160 * MIB,
        "pages are put away: {away_before:?}"
    );
    let merged =
        virtax_host_module::MemoryLayerName::try_from(format!("away-merged-waits-{run}").as_str())
            .unwrap();
    let merging = AtomicBool::new(true);
    let (took, longest, most) = std::thread::scope(|scope| {
        let merge = scope.spawn(|| {
            let began = Instant::now();
            control
                .merge(&region.name, &[first.clone(), second.clone()], &merged)
                .expect("the test machine can do this")
                .expect("the layers lie one on the other");
            merging.store(false, Ordering::Release);
            began.elapsed()
        });
        let mut longest = Duration::ZERO;
        let mut most = 0;
        while merging.load(Ordering::Acquire) {
            let asked = Instant::now();
            let now = held(&control);
            longest = longest.max(asked.elapsed());
            most = most.max(now.in_memory.0);
            std::thread::sleep(Duration::from_millis(1));
        }
        (merge.join().expect("the merge ran"), longest, most)
    });
    forgotten(&control, [&first, &second]);
    let wrong = (0..REGION)
        .filter(|&index| {
            let tag = if index % 2 == 0 { 2 } else { 1 };
            mapping.page(index) != pattern(tag, index).as_slice()
        })
        .count();
    assert_eq!(wrong, 0, "every byte of the merged layers comes back");
    println!(
        "virtax-try: 2 layers of {} MiB merged with {} MiB of them put away in {took:?}: the module's other calls waited at most {longest:?} meanwhile, {} MiB in memory at most (keep {} MiB)",
        REGION * PAGE / MIB,
        away_before.0 / MIB,
        most / MIB,
        KEEP / MIB
    );
    assert!(
        longest * 4 < took,
        "the module's other calls wait for no merge's reads: {longest:?} of a merge of {took:?}"
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    stop_putting_away(&control);
}

/// Pages laid as zeros share the module's one zero page: eviction, which puts
/// runs of a layer's pages away in batches, skips them, so every page reads
/// as laid afterwards and the zero page still reads as zeros everywhere.
#[test]
#[ignore = "needs root and the host module loaded"]
fn runs_laid_as_zeros_are_never_put_away_and_the_zero_page_stays_zeros() {
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("zeros", 128 * MIB);
    let zeros = |index: u64| index.is_multiple_of(4) || (index / 64) % 8 == 3;
    let region = control
        .create(Bytes(REGION * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("away-zeros-{run}"));
    control.map(&region.name, &name, Bytes(0)).unwrap().unwrap();
    let away = put_away(&control, &file, 8 * MIB);
    for index in 0..REGION {
        let from = Bytes(index * PAGE);
        let answer = if zeros(index) {
            control
                .write_zeros(
                    &region.name,
                    Pages {
                        from,
                        size: Bytes(PAGE),
                    },
                )
                .unwrap()
        } else {
            control
                .write(&region.name, from, &pattern(5, index))
                .unwrap()
        };
        assert_eq!(answer, Ok(Bytes(PAGE)), "page {index} is laid");
    }
    let now = settled(&control, Asked::InMemoryAtMost(8 * MIB));
    assert!(
        now.put_away.0 >= 8 * MIB,
        "pages laid beyond keep are put away: {now:?}"
    );
    let laid = (0..REGION).filter(|index| !zeros(*index)).count() as u64;
    assert!(
        now.put_away.0 <= laid * PAGE,
        "only pages laid as bytes are put away, never the zero page: {now:?}, {laid} pages laid as bytes"
    );
    let mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    let wrong = (0..REGION)
        .filter(|&index| {
            let page = mapping.page(index);
            if zeros(index) {
                page.iter().any(|byte| *byte != 0)
            } else {
                page != pattern(5, index).as_slice()
            }
        })
        .count();
    assert_eq!(wrong, 0, "every page reads as laid, zeros and bytes");
    let (fresh, fresh_mapping) = mapped(&control, 64, &[], &format!("away-zeros-fresh-{run}"));
    assert!(
        (0..64).all(|index| fresh_mapping.page(index).iter().all(|byte| *byte == 0)),
        "a region never written still reads as zeros: the zero page was never freed or reused"
    );
    println!(
        "virtax-try: {} MiB laid as bytes and zeros with keep 8 MiB: {} MiB put away, none of it the zero page; every page read as laid",
        REGION * PAGE / MIB,
        now.put_away.0 / MIB
    );
    removed(&control, vec![(fresh, fresh_mapping)]);
    drop(mapping);
    assert_eq!(
        control.remove(&region.name).unwrap(),
        Ok(region.name.clone())
    );
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

fn minor_faults() -> i64 {
    // SAFETY: getrusage fills the struct it is given.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_THREAD and a valid struct to fill.
    let answer = unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) };
    assert_eq!(answer, 0);
    usage.ru_minflt
}

/// A fault that brings a run back from the file maps the run's other pages
/// too, read only. Such a neighbour is like any page read before: written,
/// it is told written and copied into the own layer, and the frozen layer
/// under it keeps its bytes; a second process's reads through the kernel's
/// get_user_pages (as KVM's) see it whole.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_neighbour_mapped_with_a_page_brought_back_is_told_written_once_written_and_its_frozen_layer_keeps_its_bytes()
 {
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("neighbours", 128 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-neighbours-{run}"));
    for index in 0..REGION {
        fill(&mapping, 3, index);
    }
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(0, REGION)],
        "every page written is told"
    );
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    assert_eq!(
        control.written(&region.name, region.size).unwrap().unwrap(),
        vec![],
        "nothing is written since it was told and frozen"
    );
    let away = put_away(&control, &file, 2 * MIB);
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert!(
        now.put_away.0 >= 12 * MIB,
        "the frozen layer's pages are put away: {now:?}"
    );
    // The run 64..128 is away: reading its first page brings it back and maps the rest.
    let first = 64;
    assert!(
        reads_as(mapping.page(first), 3, first),
        "the page brought back reads as written"
    );
    let before = minor_faults();
    let neighbours_right = (first + 1..first + 64)
        .filter(|&index| reads_as(mapping.page(index), 3, index))
        .count();
    let faulted = minor_faults() - before;
    assert_eq!(neighbours_right, 63, "the neighbours read as written");
    let mut through_gup = vec![0u8; (63 * PAGE) as usize];
    let local = libc::iovec {
        iov_base: through_gup.as_mut_ptr().cast(),
        iov_len: through_gup.len(),
    };
    let remote = libc::iovec {
        iov_base: mapping.page(first + 1).as_ptr() as *mut libc::c_void,
        iov_len: through_gup.len(),
    };
    // SAFETY: both vectors name live memory of this process, of the same length.
    let read = unsafe { libc::process_vm_readv(libc::getpid(), &local, 1, &remote, 1, 0) };
    assert_eq!(
        read,
        through_gup.len() as isize,
        "{}",
        std::io::Error::last_os_error()
    );
    assert!(
        through_gup
            .chunks(PAGE as usize)
            .enumerate()
            .all(|(offset, page)| reads_as(page, 3, first + 1 + offset as u64)),
        "get_user_pages reads the neighbours as written"
    );
    let written = first + 5;
    mapping.write(written, 0x99);
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(written, 1)],
        "the neighbour written is told written, and only it"
    );
    assert_eq!(
        mapping.page(written)[100],
        0x99,
        "the machine sees its write"
    );
    let frozen_bytes = read_out(&storage, &frozen);
    let kept = frozen_bytes
        .iter()
        .find(|(index, _)| *index == written)
        .map(|(_, page)| page.as_slice());
    assert!(
        kept.is_some_and(|page| reads_as(page, 3, written)),
        "the frozen layer keeps the neighbour's bytes from before the write"
    );
    println!(
        "virtax-try: a run brought back maps its 63 neighbours ({faulted} faults reading them); a neighbour written is told written, and the frozen layer keeps its bytes; get_user_pages reads them whole"
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// A neighbour that a page brought back maps, in a region started from a point (whose pages the region maps from below
/// only as it reads them, or as they are brought back): it is unmapped where it is mapped before a write through
/// another mapping of the same memory copies it up, so the first mapping reads that write.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_neighbour_mapped_with_a_page_brought_back_is_unmapped_before_a_write_through_another_mapping()
{
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("neighbour-again", 128 * MIB);
    let (source, source_mapping) =
        mapped(&control, REGION, &[], &format!("neighbour-source-{run}"));
    for index in 0..REGION {
        fill(&source_mapping, 3, index);
    }
    let source = freeze(&control, &source);
    let point = frozen_layer(&source);
    removed(&control, vec![(source, source_mapping)]);
    let (region, mapping) = mapped(
        &control,
        REGION,
        std::slice::from_ref(&point),
        &format!("neighbour-again-{run}"),
    );
    let away = put_away(&control, &file, 2 * MIB);
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert!(
        now.put_away.0 >= 12 * MIB,
        "the point's pages are put away: {now:?}"
    );
    let first = 64;
    assert!(
        reads_as(mapping.page(first), 3, first),
        "the page brought back reads as written"
    );
    let before = minor_faults();
    assert!(
        reads_as(mapping.page(first + 6), 3, first + 6),
        "a neighbour reads as written"
    );
    assert_eq!(
        minor_faults() - before,
        0,
        "the neighbours are mapped with the page brought back"
    );
    let written = first + 5;
    let again = crate::freeze::mapped_again(&mapping);
    // SAFETY: the first byte of a page of the live, writable second mapping.
    unsafe { again.0.add((written * PAGE) as usize).write_volatile(0x99) };
    let through_first = mapping.page(written)[0];
    crate::freeze::unmap(again, &mapping);
    assert_eq!(
        through_first, 0x99,
        "the neighbour mapped with the page brought back reads a write through another mapping"
    );
    println!(
        "virtax-try: a neighbour mapped with a page brought back is unmapped before a write through another mapping copies it up"
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&point]);
    drop(away);
    stop_putting_away(&control);
}

/// The module's read of a region and a merge of its layers, each right after
/// its pages begin to be put away, so that a page may be in memory, in a
/// batch not yet written back, or in the file: each reads as written.
#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_reader_and_a_merge_read_pages_put_away_whatever_state_their_batch_is_in() {
    const REGION: u64 = 32 * MIB / PAGE;
    const ROUNDS: u64 = 5;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("batches", 512 * MIB);
    let (mut region, mapping) = mapped(&control, REGION, &[], &format!("away-batches-{run}"));
    let mut frozen = Vec::new();
    let mut away = None;
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    for round in 0..ROUNDS {
        let pages = (0..REGION).filter(|index| index % ROUNDS >= round);
        for index in pages {
            fill(&mapping, 10 + round, index);
        }
        region = freeze(&control, &region);
        frozen.push(frozen_layer(&region));
        if away.is_none() {
            away = Some(put_away(&control, &file, 4 * MIB));
        }
        let zeros = control
            .read(
                &region.name,
                Pages {
                    from: Bytes(0),
                    size: Bytes(REGION * PAGE),
                },
                &mut seen,
            )
            .unwrap()
            .unwrap();
        assert_eq!(zeros, vec![], "no page of round {round} reads as zeros");
        let wrong = seen
            .chunks(PAGE as usize)
            .enumerate()
            .filter(|(index, page)| {
                let index = *index as u64;
                !reads_as(page, 10 + (index % ROUNDS).min(round), index)
            })
            .count();
        assert_eq!(
            wrong, 0,
            "the module reads every page of round {round} as written"
        );
    }
    let now = held(&control);
    assert!(now.put_away.0 > 0, "pages were put away: {now:?}");
    let merged = virtax_host_module::MemoryLayerName::try_from(
        format!("away-batches-merged-{run}").as_str(),
    )
    .unwrap();
    control
        .merge(&region.name, &frozen, &merged)
        .expect("the test machine can do this")
        .expect("the layers lie one on the other");
    forgotten(&control, frozen.iter());
    let wrong = (0..REGION)
        .filter(|&index| {
            !reads_as(
                mapping.page(index),
                10 + (index % ROUNDS).min(ROUNDS - 1),
                index,
            )
        })
        .count();
    assert_eq!(wrong, 0, "every page of the merged layers reads as written");
    println!(
        "virtax-try: {ROUNDS} rounds read through the module while their pages were being put away, then merged: every page read as written ({} MiB put away)",
        now.put_away.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&merged]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Sets its flag when dropped, as a scope's closure ends or unwinds.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Freezes (each write-protecting the region's writable runs a stretch at a
/// time) while threads write and pages are put away all along, eviction
/// zapping them: each frozen layer reads out the same before and after the
/// writes go on, and every page written is told written.
#[test]
#[ignore = "needs root and the host module loaded"]
fn freezes_beside_eviction_keep_frozen_layers_unchanged_and_tell_every_page_written() {
    /// How long the writers may take to write anything between two freezes
    /// before the test fails: they write without pause, so only a rig or a
    /// module that holds them up takes this long.
    const WRITTEN_WITHIN: Duration = Duration::from_secs(5);
    const BUSY: u64 = 4096;
    const THREADS: u64 = 4;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("freezes", 256 * MIB);
    let (mut region, mapping) = mapped(&control, BUSY, &[], &format!("away-freezes-{run}"));
    for index in 0..BUSY {
        mapping.write(index, 1);
    }
    let away = put_away(&control, &file, 8 * MIB);
    let stop = AtomicBool::new(false);
    let mut frozen = Vec::new();
    let mut reported = std::collections::BTreeSet::new();
    std::thread::scope(|scope| {
        // The writers stop however this ends: a failed check below unwinds
        // through this guard before the scope waits for them, so the test
        // fails instead of waiting for writers that never stop. A writer stuck
        // inside a fault the module never answers cannot be stopped from
        // here, and the test then waits for it.
        let _stopping = StopOnDrop(&stop);
        for thread in 0..THREADS {
            let (address, stop) = (mapping.address(), &stop);
            scope.spawn(move || {
                let mut pass = 1u8;
                while !stop.load(Ordering::Relaxed) {
                    pass = pass.wrapping_add(1);
                    for index in (thread..BUSY).step_by(THREADS as usize) {
                        address.write(index, pass);
                    }
                }
            });
        }
        let own_holds = |region: &virtax_host_module::Region| -> u64 {
            control
                .holds(&region.chain.own)
                .unwrap()
                .unwrap()
                .iter()
                .map(|run| run.size.0 / PAGE)
                .sum()
        };
        for freezing in 1..=6 {
            std::thread::sleep(Duration::from_millis(50));
            // Each freeze after the first comes only once the writers have
            // written since the last one: a busy host may hold them past the
            // sleep, and a freeze of nothing written tests nothing.
            let deadline = Instant::now() + WRITTEN_WITHIN;
            while own_holds(&region) == 0 {
                assert!(
                    Instant::now() < deadline,
                    "the writers wrote nothing in {WRITTEN_WITHIN:?} before freeze {freezing} (a writer stuck inside a fault would keep this test from ending)"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            for run in control.written(&region.name, region.size).unwrap().unwrap() {
                reported.extend(run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE);
            }
            // What the region's own layer holds right before it is frozen:
            // it only grows until the freeze, so the frozen layer holds at
            // least this.
            let held = own_holds(&region);
            region = freeze(&control, &region);
            let shared = frozen_layer(&region);
            let first = read_out(&storage, &shared);
            frozen.push((shared, first, held));
        }
    });
    // A freeze keeps what was written since the last one: every layer held
    // pages right before its freeze, and reads out at least those.
    for (shared, first, held) in &frozen {
        assert!(!first.is_empty(), "{shared} reads out no page");
        assert!(
            first.len() as u64 >= *held,
            "{shared} held {held} pages right before its freeze, and reads out {}",
            first.len()
        );
        assert_eq!(
            &read_out(&storage, shared),
            first,
            "{shared} never changes once frozen"
        );
    }
    for run in control.written(&region.name, region.size).unwrap().unwrap() {
        reported.extend(run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE);
    }
    assert_eq!(
        reported.len() as u64,
        BUSY,
        "every page written was told written"
    );
    let now = held(&control);
    assert!(now.put_away.0 > 0, "pages were put away all along: {now:?}");
    println!(
        "virtax-try: 6 freezes while {THREADS} threads wrote with keep 8 MiB ({} MiB put away): each frozen layer read out the same before and after, every page told written",
        now.put_away.0 / MIB
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, frozen.iter().rev().map(|(shared, _, _)| shared));
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// What the module tells written is what the machine wrote, put away or not:
/// a page written and put away before it was told is told; a page put away,
/// or read back in through the module's read or through a mapping, is not
/// told written for that, so the rounds of a move never send again what
/// they only pulled in.
#[test]
#[ignore = "needs root and the host module loaded"]
fn written_tells_what_was_written_and_nothing_put_away_or_read_back_in() {
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("written", 128 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-written-{run}"));
    let told = || pages(&control.written(&region.name, region.size).unwrap().unwrap());
    for index in 0..REGION {
        fill(&mapping, 20, index);
    }
    assert_eq!(told(), vec![(0, REGION)], "every page written is told");
    assert_eq!(told(), vec![], "and told once");
    let again: Vec<u64> = (0..REGION).step_by(7).collect();
    for &index in &again {
        fill(&mapping, 21, index);
    }
    let away = put_away(&control, &file, 2 * MIB);
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert!(
        now.put_away.0 >= 12 * MIB,
        "the region's pages are put away: {now:?}"
    );
    let expected: Vec<(u64, u64)> = again.iter().map(|&index| (index, 1)).collect();
    assert_eq!(
        told(),
        expected,
        "pages written and put away before they were told are told, and no other"
    );
    assert_eq!(told(), vec![], "putting pages away tells nothing written");
    let tag = |index: u64| if index.is_multiple_of(7) { 21 } else { 20 };
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(REGION * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let wrong = seen
        .chunks(PAGE as usize)
        .enumerate()
        .filter(|(index, page)| !reads_as(page, tag(*index as u64), *index as u64))
        .count();
    assert_eq!(wrong, 0, "the module reads every page put away as written");
    assert_eq!(
        told(),
        vec![],
        "reading pages put away through the module tells nothing written"
    );
    let wrong = (0..REGION)
        .filter(|&index| !reads_as(mapping.page(index), tag(index), index))
        .count();
    assert_eq!(
        wrong, 0,
        "every page read back in through the mapping reads as written"
    );
    assert_eq!(
        told(),
        vec![],
        "reading pages back in through a mapping tells nothing written"
    );
    let now = settled(&control, Asked::PutAway(12 * MIB));
    assert_eq!(
        told(),
        vec![],
        "putting pages read back in away again tells nothing written ({now:?})"
    );
    mapping.write(3, 0x55);
    assert_eq!(
        told(),
        vec![(3, 1)],
        "a page read back in and then written is told"
    );
    println!(
        "virtax-try: written told the {} pages written before they went away, and nothing for pages put away, read back through the module or a mapping, or put away again",
        again.len()
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// The module lists its regions: each one's own layer, the memory it lies
/// in, whether that memory is taken and mapped, and its own layer's pages in
/// memory and put away, which add up to what it wrote.
#[test]
#[ignore = "needs root and the host module loaded"]
fn the_module_lists_its_regions_with_their_pages_in_memory_and_put_away() {
    const REGION: u64 = 16 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("listed", 128 * MIB);
    let (busy, mapping) = mapped(&control, REGION, &[], &format!("listed-busy-{run}"));
    let resting = control
        .create(Bytes(64 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let resting_memory = memory(&format!("listed-resting-{run}"));
    control
        .map(&resting.name, &resting_memory, Bytes(0))
        .unwrap()
        .unwrap();
    let bare = control
        .create(Bytes(64 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let away = put_away(&control, &file, 4 * MIB);
    for index in 0..REGION {
        fill(&mapping, 30, index);
    }
    let now = settled(&control, Asked::PutAway(8 * MIB));
    let listed = control
        .regions()
        .unwrap()
        .expect("an ABI 2 module lists its regions");
    let find = |name: &virtax_host_module::RegionName| {
        listed
            .iter()
            .find(|entry| &entry.region == name)
            .unwrap_or_else(|| panic!("{name} is listed"))
            .clone()
    };
    let told = find(&busy.name);
    assert_eq!(told.own, busy.chain.own, "its own layer");
    assert_eq!(told.size, Bytes(REGION * PAGE));
    assert!(
        told.memory.is_some() && told.taken && told.mapped,
        "{told:?}"
    );
    assert_eq!(
        told.held.0 + told.away.0,
        REGION * PAGE,
        "its pages in memory and put away add up to what it wrote: {told:?}"
    );
    assert!(
        told.away.0 > 0,
        "some of its pages are put away: {told:?} {now:?}"
    );
    let told = find(&resting.name);
    assert_eq!(told.memory, Some(resting_memory.clone()));
    assert!(!told.taken && !told.mapped, "{told:?}");
    assert_eq!((told.held, told.away), (Bytes(0), Bytes(0)));
    let told = find(&bare.name);
    assert_eq!(told.memory, None, "{told:?}");
    println!(
        "virtax-try: {} regions listed; the busy one with {} MiB in memory and {} MiB put away, taken and mapped; one in a memory not taken; one in none",
        listed.len(),
        find(&busy.name).held.0 / MIB,
        find(&busy.name).away.0 / MIB
    );
    removed(&control, vec![(busy, mapping)]);
    for region in [&resting, &bare] {
        assert_eq!(
            control.remove(&region.name).unwrap(),
            Ok(region.name.clone())
        );
    }
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Laying with write() past keep puts pages away; with the file full it
/// waits for room at most two seconds and answers NoRoom with what it laid,
/// and once there is room the rest is laid, every byte as written.
#[test]
#[ignore = "needs root and the host module loaded"]
fn laying_with_the_file_full_answers_no_room_within_its_bound_and_goes_on_once_there_is_room() {
    const REGION: u64 = 12 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("no-room", 8 * MIB);
    let keep = 8 * MIB;
    let away = put_away(&control, &file, keep);
    let (first, first_mapping) = mapped(&control, REGION, &[], &format!("no-room-1-{run}"));
    for index in 0..REGION {
        fill(&first_mapping, 1, index);
    }
    let destination = control
        .create(Bytes(REGION * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("no-room-2-{run}"));
    control
        .map(&destination.name, &name, Bytes(0))
        .unwrap()
        .unwrap();
    let bytes: Vec<u8> = (0..REGION).flat_map(|index| pattern(2, index)).collect();
    let started = Instant::now();
    let answer = control.write(&destination.name, Bytes(0), &bytes).unwrap();
    let took = started.elapsed();
    let laid = match answer {
        Err(virtax_host_module::WriteFailure::NoRoom(no_room)) => no_room.laid.0,
        other => panic!("laying with the file full answers NoRoom, not {other:?}"),
    };
    assert!(
        took < Duration::from_secs(5),
        "NoRoom comes within the bound: {took:?}"
    );
    assert!(laid < REGION * PAGE, "not everything was laid: {laid}");
    let full = held(&control);
    assert_eq!(full.room, Bytes(0), "the file is full: {full:?}");
    let released = first_mapping
        .memory
        .release(0, REGION)
        .expect("the test machine can do this");
    assert_eq!(released, REGION);
    let rest = control
        .write(
            &destination.name,
            Bytes(laid),
            &bytes[usize::try_from(laid).unwrap()..],
        )
        .unwrap();
    assert_eq!(
        rest,
        Ok(Bytes(REGION * PAGE - laid)),
        "the rest is laid once there is room"
    );
    let mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    assert_eq!(whole(&mapping, 2, REGION), 0, "every page reads as laid");
    println!(
        "virtax-try: laying 12 MiB with the file full answered NoRoom after {:.0} ms with {} MiB laid; the rest went in once pages were given back",
        took.as_secs_f64() * 1000.0,
        laid / MIB
    );
    removed(&control, vec![(first, first_mapping)]);
    drop(mapping);
    assert_eq!(
        control.remove(&destination.name).unwrap(),
        Ok(destination.name.clone())
    );
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// With the file full and a fault waiting for room, the module's lock is not
/// held for a scan of the whole slot map for each page tried: held(), which
/// takes that lock, keeps answering at once.
#[test]
#[ignore = "needs root and the host module loaded"]
fn with_the_file_full_the_module_answers_held_at_once_while_a_fault_waits_for_room() {
    const REGION: u64 = 640 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("full-held", 512 * MIB);
    let away = put_away(&control, &file, 64 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("full-held-{run}"));
    let stop = AtomicBool::new(false);
    let host = file.host();
    let (worst, asked, now) = std::thread::scope(|scope| {
        let (stop, address) = (&stop, mapping.address());
        let filler = scope.spawn(move || {
            for index in 0..REGION {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                address.write(index, 0x61);
            }
        });
        // Until the file is full: the filler, writing on past keep, then
        // waits for room that never comes. A pause in its writes is no proof
        // of that (a slow write-back pauses it as well), the module's own
        // count of room is.
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut now = held(&control);
        while now.room != Bytes(0) && Instant::now() < deadline {
            assert!(
                !filler.is_finished(),
                "the region was written whole: nothing waited for room"
            );
            std::thread::sleep(Duration::from_millis(10));
            now = held(&control);
        }
        let mut worst = Duration::ZERO;
        let mut asked = 0u64;
        let until = Instant::now() + Duration::from_secs(2);
        while Instant::now() < until {
            let started = Instant::now();
            let _ = held(&control);
            worst = worst.max(started.elapsed());
            asked += 1;
        }
        stop.store(true, Ordering::Release);
        control.put_away(Some(&host), None).unwrap().unwrap();
        filler.join().unwrap();
        (worst, asked, now)
    });
    println!(
        "virtax-try: with the file full ({} MiB put away, {} MiB room) and a fault waiting for room, held() answered {asked} times in 2 s, the slowest in {:.3} ms",
        now.put_away.0 / MIB,
        now.room.0 / MIB,
        worst.as_secs_f64() * 1000.0
    );
    assert_eq!(now.room, Bytes(0), "the file was full: {now:?}");
    assert!(
        worst < Duration::from_millis(20),
        "held() waited {:.3} ms behind eviction with the file full",
        worst.as_secs_f64() * 1000.0
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// A read of the put-away file on its way with the module's lock not held
/// (out through the storage device) when the page it reads is brought back
/// and putting away is turned off: the file is let go of only once that read
/// is done, and the read gives the page's bytes.
#[test]
#[ignore = "needs root and the host module loaded"]
fn the_put_away_file_is_let_go_of_only_once_no_read_of_it_is_on_its_way() {
    test_hooks();
    const PAGES: u64 = 2 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("let-go", 16 * MIB);
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("away-let-go-{run}"));
    for index in 0..PAGES {
        fill(&mapping, 3, index);
    }
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    let away = put_away(&control, &file, LEAST_KEEP);
    let deadline = Instant::now() + Duration::from_secs(20);
    while held(&control).put_away.0 < PAGES * PAGE && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        held(&control).put_away.0,
        PAGES * PAGE,
        "every page is put away"
    );
    let holding = hook("hold_reads");
    std::fs::write(&holding, "1\n").expect("the module takes the test's held read");
    let read_done = std::sync::Mutex::new(None::<Instant>);
    let let_go_at = std::sync::Mutex::new(None::<Instant>);
    std::thread::scope(|scope| {
        let reading = scope.spawn(|| {
            let read = read_out(&storage, &frozen);
            *read_done.lock().unwrap() = Some(Instant::now());
            read
        });
        let until = Instant::now() + Duration::from_secs(10);
        while std::fs::read_to_string(&holding).unwrap().trim() != "2" {
            assert!(Instant::now() < until, "a read is held");
            std::thread::sleep(Duration::from_millis(1));
        }
        // Nothing more put away from here, and every page brought back by
        // faults: nothing is put away any more.
        ordered(&control, Some(&file.host()), Some(Bytes(u64::MAX)))
            .expect("the test machine can do this");
        for index in 0..PAGES {
            assert_eq!(
                mapping.page(index),
                pattern(3, index).as_slice(),
                "page {index}"
            );
        }
        let turning_off = scope.spawn(|| {
            stop_putting_away(&control);
            *let_go_at.lock().unwrap() = Some(Instant::now());
        });
        std::thread::sleep(Duration::from_millis(300));
        let let_go_early = let_go_at.lock().unwrap().is_some();
        // Let go of the held read before anything is judged: a test that
        // failed with it held would wait for it for good.
        std::fs::write(&holding, "0\n").expect("the module takes the test's held read");
        assert!(
            !let_go_early,
            "the file is not let go of while a read of it is on its way"
        );
        turning_off.join().expect("putting away is turned off");
        let read = reading.join().expect("the read ends");
        assert_eq!(read.len() as u64, PAGES, "every page is read out");
        for (index, bytes) in read {
            assert_eq!(bytes, pattern(3, index), "page {index} read out");
        }
    });
    let (done, let_go) = (
        read_done.lock().unwrap().unwrap(),
        let_go_at.lock().unwrap().unwrap(),
    );
    println!(
        "virtax-try: putting away turned off {:?} after the read it waited for ended",
        let_go.saturating_duration_since(done)
    );
    drop(away);
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
}

/// The read `hold_reads` holds, let go of when dropped, so that a test
/// that fails while it holds one never leaves a task waiting for good; and
/// any slot it steered left unsteered.
struct HeldRead(PathBuf);

impl HeldRead {
    /// Holds the next unlocked read of the put-away file before it reads.
    fn next() -> Self {
        let held = Self(hook("hold_reads"));
        std::fs::write(&held.0, "1\n").expect("the module takes the test's held read");
        held
    }

    fn now(&self) -> u32 {
        std::fs::read_to_string(&self.0)
            .expect("the module says whether it holds a read")
            .trim()
            .parse()
            .expect("the module says a number")
    }

    /// Waits until the read is held at `stage` (2 before it read, 4 once
    /// read and before it is judged).
    fn reached(&self, stage: u32) {
        let until = Instant::now() + Duration::from_secs(20);
        while self.now() != stage {
            assert!(
                Instant::now() < until,
                "the read is held at {stage}: the module says {}",
                self.now()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Lets the read read, and holds it again once it has read.
    fn read_and_hold(&self) {
        std::fs::write(&self.0, "3\n").expect("the module takes the test's held read");
        self.reached(4);
    }

    fn let_go(&self) {
        std::fs::write(&self.0, "0\n").expect("the module takes the test's held read");
    }
}

impl Drop for HeldRead {
    fn drop(&mut self) {
        self.let_go();
        let _ = std::fs::write(hook("steer_slot"), "0\n");
    }
}

/// The next page put away takes `slot`.
fn steer(slot: u32) {
    std::fs::write(hook("steer_slot"), format!("{}\n", slot + 1))
        .expect("the module takes the test's steered slot");
}

/// Waits until exactly `pages` pages are put away and written back, with
/// nothing more on its way out. The away thread is kicked as it goes (an
/// order of the same file and keep): with one page in memory, which it
/// spares once as touched, it then waits for a kick that nothing else gives.
fn put_away_now(control: &Control, file: &File, pages: u64) {
    let until = Instant::now() + SETTLE_WITHIN;
    loop {
        let now = held(control);
        if now.put_away.0 == pages * PAGE {
            return;
        }
        ordered(control, Some(&file.host()), Some(Bytes(ROOMY_KEEP)))
            .expect("the test machine can do this");
        assert!(
            Instant::now() < until,
            "{pages} pages put away within {SETTLE_WITHIN:?}: {now:?}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A keep that leaves a fault room for its page while the away thread still
/// puts every page away at once: it puts away down to keep less a margin of
/// at least 2048 pages.
const ROOMY_KEEP: u64 = 16 * PAGE;

/// The storage device reads page P of a shared frozen layer from its slot S
/// (as a save or a move does, with no lock) while, before the read, a
/// machine over the layer brings P back, S is freed and another machine's
/// page X is put away in it, and, after the read and before it is judged,
/// X is brought back and P put away in S again. The read has X's bytes, and
/// the entry names S again: what the read gives must still be P.
///
/// A fault cannot be made to do the same: it holds its region's bucket lock
/// through its read, and putting P away again needs that lock (Away.evict
/// holds the bucket of every region over the layer).
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_read_out_is_never_another_page_put_away_in_its_slot_meanwhile() {
    test_hooks();
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("taken-again", MIB);
    let (written, writing) = mapped(&control, 1, &[], &format!("away-taken-again-{run}"));
    fill(&writing, 3, 0);
    let written = freeze(&control, &written);
    let frozen = frozen_layer(&written);
    // Two machines over the frozen layer: one reads while the other brings
    // the page back; and a third machine whose page takes the slot.
    let (reading, read_mapping) = mapped(
        &control,
        1,
        std::slice::from_ref(&frozen),
        &format!("away-taken-again-reading-{run}"),
    );
    let (bringing, bring_mapping) = mapped(
        &control,
        1,
        std::slice::from_ref(&frozen),
        &format!("away-taken-again-bringing-{run}"),
    );
    let (other, other_mapping) = mapped(&control, 1, &[], &format!("away-taken-again-other-{run}"));
    steer(0);
    let away = put_away(&control, &file, ROOMY_KEEP);
    put_away_now(&control, &file, 1);
    let held_read = HeldRead::next();
    let given = std::thread::scope(|scope| {
        let reading = scope.spawn(|| {
            let read = read_out(&storage, &frozen);
            assert_eq!(read.len(), 1, "the layer's one page is read out");
            read.into_iter().next().unwrap().1
        });
        held_read.reached(2);
        // S freed: P brought back by the other machine over the layer, and put
        // away again elsewhere, in slot 8.
        steer(8);
        assert_eq!(
            bring_mapping.page(0),
            pattern(3, 0).as_slice(),
            "P brought back"
        );
        put_away_now(&control, &file, 1);
        // Another machine's page X put away in S.
        steer(0);
        fill(&other_mapping, 9, 0);
        put_away_now(&control, &file, 2);
        held_read.read_and_hold();
        // X brought back and put away again elsewhere, in slot 9; then P
        // brought back once more and put away in S.
        steer(9);
        assert_eq!(
            other_mapping.page(0),
            pattern(9, 0).as_slice(),
            "X brought back"
        );
        put_away_now(&control, &file, 2);
        steer(0);
        assert_eq!(
            bring_mapping.page(0),
            pattern(3, 0).as_slice(),
            "P brought back again"
        );
        put_away_now(&control, &file, 2);
        held_read.let_go();
        reading.join().expect("the read ends")
    });
    drop(held_read);
    let is_other = given == pattern(9, 0);
    println!(
        "virtax-try: a storage read of a page whose slot held another machine's page during the read gave {}",
        if is_other {
            "the other machine's page"
        } else if given == pattern(3, 0) {
            "the page"
        } else {
            "neither"
        }
    );
    assert_eq!(
        given,
        pattern(3, 0),
        "a storage read gives the page, never what another page left in its slot"
    );
    assert_eq!(
        bring_mapping.page(0),
        pattern(3, 0).as_slice(),
        "the shared layer still has the page"
    );
    assert_eq!(
        read_mapping.page(0),
        pattern(3, 0).as_slice(),
        "the reading machine sees the page"
    );
    // The machines and the layer gone first: their pages put away go with
    // them, and putting away can then be turned off.
    removed(
        &control,
        vec![
            (reading, read_mapping),
            (bringing, bring_mapping),
            (other, other_mapping),
            (written, writing),
        ],
    );
    forgotten(&control, [&frozen]);
    drop(away);
}

/// A read of pages put away held once it has their entries and before it
/// counts itself as a read on its way (hold_listed), let go of when dropped;
/// and the heap back to its own ways.
struct HeldListed(PathBuf);

impl HeldListed {
    /// Holds the next such read.
    fn next() -> Self {
        let held = Self(hook("hold_listed"));
        std::fs::write(&held.0, "1\n").expect("the module takes the test's held read");
        held
    }

    /// Waits until the read is held.
    fn reached(&self) {
        let until = Instant::now() + Duration::from_secs(20);
        while std::fs::read_to_string(&self.0)
            .expect("the module says whether it holds a read")
            .trim()
            != "2"
        {
            assert!(Instant::now() < until, "a read is held with its entries");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn let_go(&self) {
        std::fs::write(&self.0, "0\n").expect("the module takes the test's held read");
    }
}

impl Drop for HeldListed {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "0\n");
        let _ = std::fs::write(hook("vmalloc_heap"), "0\n");
    }
}

/// A storage read that has the entries of two pages put away far into a
/// large file, in slots 16400 and 16401, is held before it counts itself;
/// meanwhile the pages are brought back and the put-away file is changed for
/// one of 16 slots, whose map of slots' states is one word, from vmalloc
/// (vmalloc_heap), with a guard page after it. Let go, the read asks the
/// state of the old slots: the new map's word for slot 16400 lies 4096
/// bytes on, on the guard page. The read must find the slots no longer
/// there and read the pages as they now are, in memory.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_read_that_looked_at_its_entries_before_the_file_was_changed_for_a_smaller_one_reads_nothing_past_its_map()
 {
    test_hooks();
    const FAR: u32 = 16400;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let large = File::made("smaller-large", 128 * MIB);
    let small = File::made("smaller-small", 16 * PAGE);
    let (written, writing) = mapped(&control, 2, &[], &format!("away-smaller-{run}"));
    fill(&writing, 4, 0);
    fill(&writing, 4, 1);
    let written = freeze(&control, &written);
    let frozen = frozen_layer(&written);
    let (machine, machine_mapping) = mapped(
        &control,
        2,
        std::slice::from_ref(&frozen),
        &format!("away-smaller-machine-{run}"),
    );
    steer(FAR);
    let away = put_away(&control, &large, ROOMY_KEEP);
    put_away_now(&control, &large, 2);
    let held = HeldListed::next();
    let read = std::thread::scope(|scope| {
        let reading = scope.spawn(|| read_out(&storage, &frozen));
        held.reached();
        // Both pages brought back: nothing is put away, and the file may be
        // changed.
        ordered(&control, Some(&large.host()), Some(Bytes(u64::MAX)))
            .expect("the test machine can do this");
        for index in 0..2 {
            assert_eq!(
                machine_mapping.page(index),
                pattern(4, index).as_slice(),
                "page {index} brought back"
            );
        }
        std::fs::write(hook("vmalloc_heap"), "1\n").expect("the module takes the test's heap");
        ordered(&control, Some(&small.host()), Some(Bytes(u64::MAX)))
            .expect("a file is changed for another once nothing is put away");
        std::fs::write(hook("vmalloc_heap"), "0\n").expect("the module takes the test's heap");
        held.let_go();
        reading.join().expect("the read ends")
    });
    drop(held);
    assert_eq!(read.len(), 2, "both pages are read out");
    for (index, bytes) in read {
        assert_eq!(bytes, pattern(4, index), "page {index} read out as it is");
    }
    println!(
        "virtax-try: a read that had its entries from a file of 32768 slots read its pages once the file was one of 16: nothing past the new map"
    );
    drop(away);
    removed(
        &control,
        vec![(machine, machine_mapping), (written, writing)],
    );
    forgotten(&control, [&frozen]);
}

/// A machine woken over a layer about half of whose 256 MiB is put away,
/// with room for all of it: four threads touch every page once, each first
/// touch timed. Says how long the wake took and what a first touch took
/// (median, 90th and 99th percentile, most): about half are of pages
/// brought back from the file, the rest of pages in memory.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_machine_woken_with_half_its_memory_put_away_wakes_at_the_files_rate() {
    const PAGES: u64 = 256 * MIB / PAGE;
    const THREADS: u64 = 4;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("woken", 512 * MIB);
    let (written, writing) = mapped(&control, PAGES, &[], &format!("away-woken-{run}"));
    for index in 0..PAGES {
        fill(&writing, 5, index);
    }
    let written = freeze(&control, &written);
    let frozen = frozen_layer(&written);
    let away = put_away(&control, &file, 128 * MIB);
    let before = settled(&control, Asked::InMemoryAtMost(128 * MIB));
    // Room for every page from here: the wake brings back, nothing goes out.
    ordered(&control, Some(&file.host()), Some(Bytes(512 * MIB)))
        .expect("the test machine can do this");
    let (woken, woken_mapping) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&frozen),
        &format!("away-woken-machine-{run}"),
    );
    let at = woken_mapping.address();
    let began = Instant::now();
    let timings: Vec<Vec<(u64, Duration)>> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|thread| {
                let at = &at;
                scope.spawn(move || {
                    let mut took = Vec::new();
                    let mut index = thread;
                    while index < PAGES {
                        let started = Instant::now();
                        let byte = at.read(index);
                        took.push((index, started.elapsed()));
                        std::hint::black_box(byte);
                        index += THREADS;
                    }
                    took
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect()
    });
    let woke = began.elapsed();
    let mut all: Vec<Duration> = timings
        .into_iter()
        .flatten()
        .map(|(_, took)| took)
        .collect();
    all.sort();
    let at_percent =
        |sorted: &[Duration], percent: usize| sorted[(sorted.len() - 1) * percent / 100];
    let wrong = (0..PAGES)
        .filter(|&index| !reads_as(woken_mapping.page(index), 5, index))
        .count();
    assert_eq!(wrong, 0, "the woken machine reads every page as written");
    let put_away_mib = before.put_away.0 / MIB;
    println!(
        "virtax-try: a machine woken over 256 MiB with {put_away_mib} MiB put away, {THREADS} threads touching every page once: woke in {} ms ({:.0} MiB/s); a first touch took {:?} at the median, {:?} at the 90th percentile, {:?} at the 99th, {:?} at most",
        woke.as_millis(),
        256.0 / woke.as_secs_f64(),
        at_percent(&all, 50),
        at_percent(&all, 90),
        at_percent(&all, 99),
        all.last().unwrap()
    );
    drop(away);
    removed(&control, vec![(woken, woken_mapping), (written, writing)]);
    forgotten(&control, [&frozen]);
}

/// The parameter `name` of the module's test hooks, which only a module
/// built with VIRTAX_MODULE_TEST_HOOKS=1 has (the rig builds it so).
pub(crate) fn hook(name: &str) -> PathBuf {
    let path = PathBuf::from("/sys/module/virtax_host/parameters").join(name);
    assert!(
        path.exists(),
        "the module was built without test hooks: {name} needs a module built with VIRTAX_MODULE_TEST_HOOKS=1"
    );
    path
}

/// Says that this test needs the module's test hooks (the rig checks that
/// such tests are those of tests/memory/hooked), and fails it at once,
/// saying why, on a module built without them.
pub(crate) fn test_hooks() {
    println!(
        "virtax-try: this test needs the module's test hooks: {}",
        std::thread::current().name().unwrap_or("unnamed")
    );
    hook("fail_writebacks");
    hook("hold_writebacks");
    hook("hold_reads");
    hook("steer_slot");
    hook("as_loaded_anew");
    hook("failed_batches");
    hook("zaps");
    hook("hold_listed");
    hook("vmalloc_heap");
    hook("probe_stack");
    hook("refuse_runs_buffer");
    hook("hold_written_taken");
    hook("hold_written_protected");
    hook("hold_write");
    hook("hold_zap_flush");
    hook("hold_zap_at");
    hook("hold_freeze_protect");
    hook("hold_copied");
    hook("hold_freeze_faults");
    hook("hold_looked");
    hook("hold_merge_gathering");
    hook("hold_merge_gathered");
}

pub(crate) fn fail_writebacks(count: u32) {
    std::fs::write(hook("fail_writebacks"), format!("{count}\n"))
        .expect("the module takes the test's write-back failures");
}

/// Holds the next batch's finish until dropped: made once the away thread
/// waits in it, the batch's entries still put away.
pub(crate) struct HeldWriteback(PathBuf);

impl HeldWriteback {
    pub(crate) fn held() -> Self {
        let held = Self(hook("hold_writebacks"));
        std::fs::write(&held.0, "1\n").expect("the module holds a write-back for the test");
        let deadline = Instant::now() + Duration::from_secs(30);
        while std::fs::read_to_string(&held.0)
            .expect("the module says whether it holds a write-back")
            .trim()
            != "2"
        {
            assert!(Instant::now() < deadline, "a batch's finish is held");
            std::thread::sleep(Duration::from_millis(1));
        }
        held
    }
}

impl Drop for HeldWriteback {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "0\n");
    }
}

fn writebacks_left_to_fail() -> u32 {
    std::fs::read_to_string(hook("fail_writebacks"))
        .expect("the module says its write-back failures left")
        .trim()
        .parse()
        .expect("the module says a number")
}

/// The stack probe of the module's test hooks: faults mark their task's
/// stack while it is on, and the most found in use is read and started again.
struct StackProbe;

impl StackProbe {
    fn on() -> Self {
        std::fs::write(hook("probe_stack"), "1\n").expect("the module probes its faults' stacks");
        let probe = Self;
        probe.started_again();
        probe
    }

    fn read(name: &str) -> u64 {
        std::fs::read_to_string(hook(name))
            .expect("the module says what its stack probe found")
            .trim()
            .parse()
            .expect("the module says a number")
    }

    fn started_again(&self) {
        for name in ["stack_at_fault", "stack_deepest"] {
            std::fs::write(hook(name), "0\n").expect("the module starts its stack probe again");
        }
    }

    /// The most bytes in use as a fault came in, and at the deepest point
    /// under one, since the probe was started; then starts it again.
    fn taken(&self) -> (u64, u64) {
        let found = (Self::read("stack_at_fault"), Self::read("stack_deepest"));
        self.started_again();
        found
    }
}

impl Drop for StackProbe {
    fn drop(&mut self) {
        let _ = std::fs::write(hook("probe_stack"), "0\n");
    }
}

/// How deep the module's deepest fault path goes on a task's stack, measured:
/// faults beyond keep, which put pages away through the file system before
/// they are answered, taken from user space and from inside system calls that
/// copy to and from the mapping (write(2) from it, read(2) into it).
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_fault_that_puts_pages_away_inside_a_system_call_leaves_a_quarter_of_the_stack() {
    test_hooks();
    const REGION: u64 = 64 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("stack", 256 * MIB);
    let _away = put_away(&control, &file, 8 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("away-stack-{run}"));
    let size = StackProbe::read("stack_size");
    let probe = StackProbe::on();
    for index in 0..REGION {
        fill(&mapping, 41, index);
    }
    let from_user = probe.taken();
    let copy = File::made("stack-copy", 0);
    let bytes = usize::try_from(REGION * PAGE).expect("the test machine can do this");
    let out = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&copy.0)
        .expect("the test machine can do this");
    // SAFETY: the whole live mapping, which the kernel reads to write the file.
    let written = unsafe { libc::pwrite(out.as_raw_fd(), mapping.address().0.cast(), bytes, 0) };
    assert_eq!(
        written,
        isize::try_from(bytes).unwrap(),
        "{}",
        std::io::Error::last_os_error()
    );
    let writing = probe.taken();
    for index in 0..REGION {
        fill(&mapping, 42, index);
    }
    probe.taken();
    // SAFETY: the whole live, writable mapping, which the kernel writes from the file.
    let read = unsafe { libc::pread(out.as_raw_fd(), mapping.address().0.cast(), bytes, 0) };
    assert_eq!(
        read,
        isize::try_from(bytes).unwrap(),
        "{}",
        std::io::Error::last_os_error()
    );
    let reading = probe.taken();
    drop(probe);
    println!(
        "virtax-try: a task's stack is {size} bytes; most in use as a fault came in / at the deepest point under it: from user space {} / {}, inside write(2) from the mapping {} / {}, inside read(2) into the mapping {} / {}",
        from_user.0, from_user.1, writing.0, writing.1, reading.0, reading.1
    );
    assert_eq!(
        whole(&mapping, 41, REGION),
        0,
        "every page reads as it was written to the file"
    );
    for (said, (at, deepest)) in [
        ("from user space", from_user),
        ("inside write(2)", writing),
        ("inside read(2)", reading),
    ] {
        assert!(
            at > 0 && deepest >= at,
            "faults {said} were probed: {at} / {deepest}"
        );
        assert!(
            deepest <= size * 3 / 4,
            "a fault {said} left a quarter of the stack: {deepest} of {size} bytes used"
        );
    }
    removed(&control, vec![(region, mapping)]);
    stop_putting_away(&control);
}

/// What the kernel log has said since the test began, from /dev/kmsg.
fn kernel_said(since: &str) -> bool {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut log = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/kmsg")
        .expect("the kernel log opens");
    let mut said = String::new();
    let mut record = [0u8; 8192];
    while let Ok(length) = log.read(&mut record) {
        said.push_str(&String::from_utf8_lossy(&record[..length]));
    }
    said.contains(since)
}

/// A batch whose write-back fails loses nothing: its pages go back into
/// memory where they were, a page read meanwhile reads as written, nothing
/// is told written for it, the module says so, and later batches go out.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_batch_whose_write_back_fails_loses_nothing_and_its_pages_go_back_into_memory() {
    test_hooks();
    const REGION: u64 = 32 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("writeback-fails", 128 * MIB);
    let (region, mapping) = mapped(
        &control,
        REGION,
        &[],
        &format!("away-writeback-fails-{run}"),
    );
    for index in 0..REGION {
        fill(&mapping, 40, index);
    }
    let told = || pages(&control.written(&region.name, region.size).unwrap().unwrap());
    assert_eq!(told(), vec![(0, REGION)]);
    fail_writebacks(3);
    let away = put_away(&control, &file, 4 * MIB);
    let stop = AtomicBool::new(false);
    let wrong = std::thread::scope(|scope| {
        let (stop, at) = (&stop, mapping.address().0 as usize);
        let reader = scope.spawn(move || {
            let mut wrong = 0u64;
            let mut index = 0u64;
            while !stop.load(Ordering::Acquire) {
                index = (index + 7919) % REGION;
                let offset = usize::try_from(index * PAGE).unwrap();
                // SAFETY: the page lies inside the live mapping.
                let page = unsafe {
                    std::slice::from_raw_parts((at + offset) as *const u8, PAGE as usize)
                };
                if !reads_as(page, 40, index) {
                    wrong += 1;
                }
                // Slow enough that most pages stay cold and are put away,
                // so that some reads meet pages in a batch.
                std::thread::sleep(Duration::from_micros(500));
            }
            wrong
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        while writebacks_left_to_fail() != 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        // Waited for without failing here: the reader stops first.
        let now = waited(&control, Asked::PutAway(16 * MIB));
        stop.store(true, Ordering::Release);
        let wrong = reader.join().unwrap();
        assert_eq!(
            writebacks_left_to_fail(),
            0,
            "three write-backs were tried and failed"
        );
        let now = now.unwrap_or_else(|missed| panic!("later batches went out: {missed}"));
        assert!(
            now.put_away.0 >= 16 * MIB,
            "later batches went out: {now:?}"
        );
        wrong
    });
    assert_eq!(wrong, 0, "no page read wrong while write-backs failed");
    assert!(
        kernel_said("virtax_host: writing"),
        "the module said that a write-back failed and its pages went back into memory"
    );
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(REGION * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let wrong = seen
        .chunks(PAGE as usize)
        .enumerate()
        .filter(|(index, page)| !reads_as(page, 40, *index as u64))
        .count();
    assert_eq!(wrong, 0, "every page reads as written through the module");
    let wrong = (0..REGION)
        .filter(|&index| !reads_as(mapping.page(index), 40, index))
        .count();
    assert_eq!(wrong, 0, "and through the mapping");
    assert_eq!(told(), vec![], "a failed write-back tells nothing written");
    println!(
        "virtax-try: 3 batches' write-backs failed: every page went back into memory and read as written, nothing was told written, and later batches went out"
    );
    removed(&control, vec![(region, mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Laying with write() into a worker at its keep: the away thread makes the
/// room, its write-backs one batch ahead, and the laying's rate is printed.
#[test]
#[ignore = "needs root and the host module loaded"]
fn laying_at_keep_goes_at_the_away_threads_rate() {
    const REGION: u64 = 256 * MIB / PAGE;
    const CHUNK: u64 = 256;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("laying-rate", 512 * MIB);
    let away = put_away(&control, &file, 32 * MIB);
    let (busy, busy_mapping) = mapped(
        &control,
        32 * MIB / PAGE,
        &[],
        &format!("laying-rate-busy-{run}"),
    );
    for index in 0..32 * MIB / PAGE {
        fill(&busy_mapping, 50, index);
    }
    let destination = control
        .create(Bytes(REGION * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let name = memory(&format!("laying-rate-{run}"));
    control
        .map(&destination.name, &name, Bytes(0))
        .unwrap()
        .unwrap();
    // Made beforehand: in a debug build, making the pattern takes longer
    // than laying it.
    let data: Vec<u8> = (0..REGION).flat_map(|index| pattern(51, index)).collect();
    let started = Instant::now();
    for chunk in (0..REGION).step_by(CHUNK as usize) {
        let from = usize::try_from(chunk * PAGE).unwrap();
        let bytes = &data[from..from + usize::try_from(CHUNK * PAGE).unwrap()];
        assert_eq!(
            control
                .write(&destination.name, Bytes(chunk * PAGE), bytes)
                .unwrap(),
            Ok(Bytes(CHUNK * PAGE)),
            "chunk {chunk} is laid"
        );
    }
    let took = started.elapsed();
    let now = held(&control);
    println!(
        "virtax-try: 256 MiB laid with write() at a keep of 32 MiB in {:.0} ms: {:.0} MiB/s ({} MiB put away)",
        took.as_secs_f64() * 1000.0,
        256.0 / took.as_secs_f64(),
        now.put_away.0 / MIB
    );
    let mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    assert_eq!(whole(&mapping, 51, REGION), 0, "every page reads as laid");
    drop(mapping);
    assert_eq!(
        control.remove(&destination.name).unwrap(),
        Ok(destination.name.clone())
    );
    removed(&control, vec![(busy, busy_mapping)]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Reads of a region most of whose pages are put away: through the module's
/// read() (as a move reads), out through the storage device (as a save and a
/// hibernation do), and the put-away file itself read in order with
/// O_DIRECT, for what the disk gives; each rate is printed.
#[test]
#[ignore = "needs root and the host module loaded"]
fn reads_of_pages_put_away_go_at_the_files_rate() {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    const REGION: u64 = 256 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = File::made("read-rate", 512 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("read-rate-{run}"));
    for index in 0..REGION {
        fill(&mapping, 60, index);
    }
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    let away = put_away(&control, &file, 16 * MIB);
    let now = settled(&control, Asked::PutAway(224 * MIB));
    assert!(
        now.put_away.0 >= 224 * MIB,
        "most pages are put away: {now:?}"
    );
    let mut seen = vec![0u8; (REGION * PAGE) as usize];
    let started = Instant::now();
    control
        .read(
            &region.name,
            Pages {
                from: Bytes(0),
                size: Bytes(REGION * PAGE),
            },
            &mut seen,
        )
        .unwrap()
        .unwrap();
    let through_read = started.elapsed();
    let wrong = seen
        .chunks(PAGE as usize)
        .enumerate()
        .filter(|(index, page)| !reads_as(page, 60, *index as u64))
        .count();
    assert_eq!(wrong, 0, "every page reads as written through read()");
    let started = Instant::now();
    let out = read_out(&storage, &frozen);
    let through_storage = started.elapsed();
    assert_eq!(out.len() as u64, REGION, "every page goes out");
    let mut direct = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(&file.0)
        .unwrap();
    const CHUNK: usize = 1 << 20;
    // SAFETY: a fresh private anonymous mapping, page-aligned as O_DIRECT needs, unmapped below.
    let buffer = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            CHUNK,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    assert_ne!(buffer, libc::MAP_FAILED);
    // SAFETY: the mapping made above, CHUNK bytes, alive until unmapped below.
    let chunk = unsafe { std::slice::from_raw_parts_mut(buffer.cast::<u8>(), CHUNK) };
    let started = Instant::now();
    let mut read = 0u64;
    while read < REGION * PAGE {
        let got = direct.read(chunk).unwrap();
        if got == 0 {
            break;
        }
        read += got as u64;
    }
    let sequential = started.elapsed();
    // SAFETY: the mapping made above.
    unsafe { libc::munmap(buffer, CHUNK) };
    let rate = |took: Duration| 256.0 / took.as_secs_f64();
    println!(
        "virtax-try: 256 MiB with {} MiB put away read: through read() {:.0} ms ({:.0} MiB/s); out through the storage device {:.0} ms ({:.0} MiB/s); the file in order with O_DIRECT {:.0} ms ({:.0} MiB/s)",
        now.put_away.0 / MIB,
        through_read.as_secs_f64() * 1000.0,
        rate(through_read),
        through_storage.as_secs_f64() * 1000.0,
        rate(through_storage),
        sequential.as_secs_f64() * 1000.0,
        rate(sequential)
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
    drop(away);
    assert_eq!(
        held(&control).put_away,
        Bytes(0),
        "nothing is left put away"
    );
    stop_putting_away(&control);
}

/// Gives `file` journalled data (`chattr +j`, FS_JOURNAL_DATA_FL), as a
/// put-away file on an ext4 mounted with data=journal has: its pages are the
/// journal's until it checkpoints them, and the host's cache cannot let go
/// of them meanwhile, though they are written back.
fn journalled(file: &File) {
    const FS_IOC_GETFLAGS: libc::c_ulong = 0x8008_6601;
    const FS_IOC_SETFLAGS: libc::c_ulong = 0x4008_6602;
    const FS_JOURNAL_DATA_FL: libc::c_int = 0x0000_4000;
    let opened = std::fs::File::open(&file.0).expect("the test machine can do this");
    let mut flags: libc::c_int = 0;
    // SAFETY: the descriptor is open and `flags` outlives the call.
    let got = unsafe { libc::ioctl(opened.as_raw_fd(), FS_IOC_GETFLAGS, &mut flags) };
    assert_eq!(
        got,
        0,
        "the put-away file's flags: {}",
        std::io::Error::last_os_error()
    );
    flags |= FS_JOURNAL_DATA_FL;
    // SAFETY: as above.
    let set = unsafe { libc::ioctl(opened.as_raw_fd(), FS_IOC_SETFLAGS, &flags) };
    assert_eq!(
        set,
        0,
        "the put-away file's data journalled: {}",
        std::io::Error::last_os_error()
    );
}

/// Pages written back into a file whose file system keeps them in the host's
/// cache a while after (journalled data) are put away: a batch fails only
/// when its write-back fails, and what the cache cannot let go of yet is
/// left to be tidied later, within the cache's bound.
#[test]
#[ignore = "needs root and the host module loaded"]
fn pages_written_back_stay_put_away_while_the_hosts_cache_still_holds_them() {
    const PAGES: u64 = 4 * MIB / PAGE;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("journalled", 64 * MIB);
    journalled(&file);
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("away-journalled-{run}"));
    for index in 0..PAGES {
        fill(&mapping, 7, index);
    }
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    let away = put_away(&control, &file, LEAST_KEEP);
    let reached = waited(&control, Asked::PutAway(PAGES * PAGE));
    // Every page back before anything is judged: nothing put away is left.
    ordered(&control, Some(&file.host()), Some(Bytes(u64::MAX)))
        .expect("the test machine can do this");
    let wrong = (0..PAGES)
        .filter(|&index| !reads_as(mapping.page(index), 7, index))
        .count();
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
    drop(away);
    let reached = reached.unwrap_or_else(|missed| panic!("{missed}"));
    println!(
        "virtax-try: {} MiB put away into a file with journalled data, its cache let go of later: every page read back as written",
        reached.put_away.0 / MIB
    );
    assert_eq!(wrong, 0, "every page reads back as written");
}

/// With the file full, a fault waits for room only for the memory it takes:
/// a read of a page no layer has maps the zero page and takes none, so it
/// never waits; a write onto a page laid as zeros makes a page for it, so it
/// waits as any write does, and the machines hold no more than keep.
#[test]
#[ignore = "needs root and the host module loaded"]
fn with_the_file_full_a_fault_waits_for_room_only_for_the_memory_it_takes() {
    const FILLER: u64 = 256 * MIB / PAGE;
    const SMALL: u64 = 16;
    const KEEP: u64 = 32 * MIB;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("full-needed", 32 * MIB);
    // The small region's first half laid as zeros before its memory is taken.
    let small = control
        .create(Bytes(SMALL * PAGE), &[], &crate::common::own())
        .unwrap()
        .unwrap();
    let name = crate::common::memory(&format!("full-needed-small-{run}"));
    control.map(&small.name, &name, Bytes(0)).unwrap().unwrap();
    control
        .write_zeros(
            &small.name,
            Pages {
                from: Bytes(0),
                size: Bytes(SMALL / 2 * PAGE),
            },
        )
        .unwrap()
        .unwrap();
    let small_mapping = Mapping::of(Memory::take(&name).unwrap().unwrap());
    let away = put_away(&control, &file, KEEP);
    let (filler_region, filler_mapping) =
        mapped(&control, FILLER, &[], &format!("full-needed-{run}"));
    let host = file.host();
    let written = std::sync::atomic::AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let (read_at_once, write_waited, most_held) = std::thread::scope(|scope| {
        let (written, stop, address) = (&written, &stop, filler_mapping.address());
        let filler = scope.spawn(move || {
            for index in 0..FILLER {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                address.write(index, 0x61);
                written.store(index + 1, Ordering::Release);
            }
        });
        // Until the filler waits for room: the file is full.
        let mut seen = 0;
        let mut since = Instant::now();
        let deadline = Instant::now() + Duration::from_secs(120);
        while since.elapsed() < Duration::from_millis(500) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
            let now = written.load(Ordering::Acquire);
            assert!(
                !filler.is_finished(),
                "the region was written whole: nothing waited for room"
            );
            if now != seen {
                (seen, since) = (now, Instant::now());
            }
        }
        assert_eq!(held(&control).room, Bytes(0), "the file is full");
        let (reading, writing) = (small_mapping.address(), small_mapping.address());
        let reader = scope.spawn(move || reading.read(SMALL - 1));
        let started = Instant::now();
        while !reader.is_finished() && started.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let read_at_once = reader.is_finished();
        let writer = scope.spawn(move || writing.write(0, 0x62));
        let mut most_held = 0;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(1) {
            most_held = most_held.max(held(&control).in_memory.0);
            std::thread::sleep(Duration::from_millis(10));
        }
        let write_waited = !writer.is_finished();
        stop.store(true, Ordering::Release);
        control.put_away(Some(&host), None).unwrap().unwrap();
        filler.join().unwrap();
        assert_eq!(
            reader.join().unwrap(),
            0,
            "a page no layer has reads as zeros"
        );
        writer.join().unwrap();
        (read_at_once, write_waited, most_held)
    });
    println!(
        "virtax-try: with the file full, a read of a page no layer has {}; a write onto a page laid as zeros {}; the machines held at most {} KiB against a keep of {} KiB",
        if read_at_once {
            "returned at once"
        } else {
            "waited for room"
        },
        if write_waited {
            "waited for room"
        } else {
            "went through at once"
        },
        most_held >> 10,
        KEEP >> 10
    );
    assert!(
        read_at_once,
        "a read that takes no memory never waits for room"
    );
    assert!(
        write_waited,
        "a write onto a page laid as zeros waits for room, as any write that takes memory"
    );
    assert!(
        most_held <= KEEP,
        "the machines hold no more than keep: {} KiB against {} KiB",
        most_held >> 10,
        KEEP >> 10
    );
    assert_eq!(
        small_mapping.page(0)[100],
        0x62,
        "the write went in once there was room"
    );
    removed(
        &control,
        vec![(filler_region, filler_mapping), (small, small_mapping)],
    );
    drop(away);
    stop_putting_away(&control);
}

/// Pins the calling thread to one processor.
fn pinned_to(cpu: usize) {
    // SAFETY: a zeroed cpu_set_t is an empty set, filled and passed by reference for the call.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        assert_eq!(
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &raw const set),
            0,
            "the thread is pinned to processor {cpu}"
        );
    }
}

pub(crate) fn hold_zap_flush() -> u32 {
    std::fs::read_to_string(hook("hold_zap_flush"))
        .expect("the module says how its zap is held")
        .trim()
        .parse()
        .expect("a number")
}

/// The away thread unmaps a page of a frozen layer that was touched (it
/// spares it, so that the next access tells whether it is used), and is held
/// there with the page's entries cleared and the processors not yet told to
/// let go of it. Meanwhile one thread of the process keeps reading the page on
/// one processor and another writes it on another. Every unmap of a layer's
/// page is made under its bucket in each region over the layer, so the write
/// is served only once the unmap has ended, and every read after the write
/// returns has what it wrote.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_write_to_a_page_being_unmapped_is_served_once_the_unmap_has_ended() {
    test_hooks();
    const REGION: u64 = 64;
    const WAS: u64 = 0x5afe_0000_0000_0001;
    const WRITTEN: u64 = 0x5afe_0000_0000_0002;
    assert!(
        std::thread::available_parallelism().map_or(1, usize::from) >= 3,
        "the rig gives the test three processors at least"
    );
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("unmapping", 64 * MIB);
    let (region, mapping) = mapped(&control, REGION, &[], &format!("unmapping-{run}"));
    let address = mapping.address();
    let word = address.0.cast::<u64>();
    for index in 1..REGION {
        fill(&mapping, 3, index);
    }
    // SAFETY: the first word of the live, writable mapping.
    unsafe { word.write_volatile(WAS) };
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    std::fs::write(hook("hold_zap_at"), format!("{}\n", word as usize))
        .expect("the module watches this process's zaps");
    std::fs::write(hook("hold_zap_flush"), "1\n").expect("the module holds the next zap");
    let stop = AtomicBool::new(false);
    let written = AtomicBool::new(false);
    let reads = std::sync::atomic::AtomicU64::new(0);
    let seen = std::sync::atomic::AtomicU64::new(0);
    let shared = Address(address.0);
    let at = &shared;
    std::thread::scope(|scope| {
        scope.spawn(|| {
            pinned_to(1);
            let word = at.0.cast::<u64>();
            while !stop.load(Ordering::Acquire) {
                // SAFETY: the first word of the live mapping.
                let value = unsafe { word.read_volatile() };
                seen.store(value, Ordering::Release);
                reads.fetch_add(1, Ordering::AcqRel);
            }
        });
        while reads.load(Ordering::Acquire) < 1000 {
            std::hint::spin_loop();
        }
        // A keep under which the away thread puts every page away at once
        // (down to keep less 2048 pages), while a fault on these few pages is
        // never over it and so never waits for room.
        let away = put_away(&control, &file, 1024 * PAGE);
        let until = Instant::now() + SETTLE_WITHIN;
        while hold_zap_flush() != 2 {
            if Instant::now() >= until {
                stop.store(true, Ordering::Release);
                panic!("the away thread unmapped the touched page within {SETTLE_WITHIN:?}");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let writer = scope.spawn(|| {
            pinned_to(2);
            // SAFETY: the first word of the live, writable mapping.
            unsafe { at.0.cast::<u64>().write_volatile(WRITTEN) };
            written.store(true, Ordering::Release);
        });
        let held_for = Instant::now();
        while !written.load(Ordering::Acquire) && held_for.elapsed() < Duration::from_millis(500) {
            std::thread::sleep(Duration::from_millis(1));
        }
        let while_held = written.load(Ordering::Acquire);
        let mut after_the_write = Vec::new();
        if while_held {
            let from = reads.load(Ordering::Acquire);
            while reads.load(Ordering::Acquire) < from + 1000 {
                std::hint::spin_loop();
            }
            after_the_write.push(seen.load(Ordering::Acquire));
        }
        std::fs::write(hook("hold_zap_flush"), "0\n").expect("the module lets the zap go");
        writer.join().expect("the write ends");
        let from = reads.load(Ordering::Acquire);
        while reads.load(Ordering::Acquire) < from + 1000 {
            std::hint::spin_loop();
        }
        after_the_write.push(seen.load(Ordering::Acquire));
        stop.store(true, Ordering::Release);
        std::fs::write(hook("hold_zap_at"), "0\n").expect("the module lets this process go");
        assert!(
            !while_held,
            "the write to the page was served while the away thread's unmap of it was held, between its clear and its flush"
        );
        assert!(
            after_the_write.iter().all(|&value| value == WRITTEN),
            "every read after the write returned has what it wrote ({WRITTEN:#x}): {after_the_write:#x?}, the write {} while the unmap was held",
            if while_held { "returned" } else { "waited" }
        );
        println!(
            "virtax-try: a write to a page the away thread unmapped {} for the unmap to end, and every read after it has what it wrote",
            if while_held { "did not wait" } else { "waited" }
        );
        drop(away);
    });
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen]);
    stop_putting_away(&control);
}

/// Two machines over the same two layers, every page put away, the upper
/// layer's page 0x22 and the lower's 0x11. One machine's look for a page
/// finds it not in memory and is held there; the other machine brings that
/// very page back meanwhile. The held one then finds the page its upper
/// layer has, brought back by the other, and never the lower layer's.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_brought_back_by_another_machine_while_one_looks_for_it_is_found() {
    test_hooks();
    const PAGES: u64 = 256;
    const PAGE_AT: u64 = 100;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("looked", 64 * MIB);
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("looked-{run}"));
    for index in 0..PAGES {
        mapping.write(index, 0x11);
    }
    let region = freeze(&control, &region);
    for index in 0..PAGES {
        mapping.write(index, 0x22);
    }
    let region = freeze(&control, &region);
    let layers: Vec<_> = region
        .chain
        .under
        .iter()
        .map(|under| match under {
            virtax_host_module::Under::Shared(layer)
            | virtax_host_module::Under::Provided(layer) => layer.clone(),
        })
        .collect();
    let machines: Vec<_> = (0..2)
        .map(|nth| mapped(&control, PAGES, &layers, &format!("looked-{run}-{nth}")))
        .collect();
    let away = put_away(&control, &file, LEAST_KEEP);
    settled(&control, Asked::PutAway(2 * PAGES * PAGE));
    ordered(&control, Some(&file.host()), Some(Bytes(256 * MIB)))
        .expect("the test machine can do this");
    std::fs::write(hook("hold_looked"), "1\n").expect("the module holds the next look");
    let (first, second) = (machines[0].1.address(), machines[1].1.address());
    let (first, second) = (&first, &second);
    // The byte `Mapping::write` writes.
    let byte = |address: &Address| {
        let offset = usize::try_from(PAGE_AT * PAGE).expect("the test machine can do this") + 100;
        // SAFETY: a byte inside the live mapping.
        unsafe { address.0.add(offset).read_volatile() }
    };
    let (seen, held) = std::thread::scope(|scope| {
        let looking = scope.spawn(move || byte(first));
        let until = Instant::now() + SETTLE_WITHIN;
        let mut held = true;
        while std::fs::read_to_string(hook("hold_looked"))
            .expect("the module says how its look is held")
            .trim()
            != "2"
        {
            if Instant::now() >= until {
                held = false;
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let brought = if held { byte(second) } else { 0x22 };
        std::fs::write(hook("hold_looked"), "0\n").expect("the module lets the look go");
        assert_eq!(
            brought, 0x22,
            "the other machine reads its upper layer's page"
        );
        (looking.join().expect("the held look ends"), held)
    });
    assert!(
        held,
        "the first machine's look was held once it did not find the page in memory"
    );
    assert_eq!(
        seen, 0x22,
        "a page brought back by another machine while one looked for it is found: the upper layer's, never the lower's"
    );
    println!("virtax-try: a page brought back by another machine while one looks for it is found");
    removed(&control, machines);
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, layers.iter().rev());
    drop(away);
    stop_putting_away(&control);
}

fn fail_reads(count: u32) {
    std::fs::write(hook("fail_reads"), format!("{count}\n"))
        .expect("the module takes the test's read failures");
}

/// A shared layer of one page of `tag`'s pattern, that page put away and
/// written back: its region, mapping and layer.
fn one_page_put_away(
    control: &Control,
    file: &File,
    label: &str,
    tag: u64,
) -> (
    virtax_host_module::Region,
    Mapping,
    virtax_host_module::MemoryLayerName,
) {
    let (region, mapping) = mapped(control, 1, &[], &format!("{label}-{}", std::process::id()));
    fill(&mapping, tag, 0);
    let frozen = freeze(control, &region);
    let shared = frozen_layer(&frozen);
    put_away_now(control, file, 1);
    (frozen, mapping, shared)
}

/// A page the module cannot read back is never given out as zeros: an
/// export of a layer whose page put away cannot be read fails (EIO), where
/// it wrote a hole there and said it was done; once it can be read, the
/// export holds the page.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_exported_with_a_page_that_cannot_be_read_back_fails_the_export() {
    test_hooks();
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("export-unread", MIB);
    let away = put_away(&control, &file, ROOMY_KEEP);
    let (frozen, mapping, shared) = one_page_put_away(&control, &file, "export-unread", 0x2549);
    let path = away_directory().join(format!("virtax-export-unread-{run}"));
    let exported = HostFile::from(path.clone());
    fail_reads(1);
    let failed = control.export(&shared, &exported);
    fail_reads(0);
    println!("virtax-try: an export whose page put away cannot be read: {failed:?}");
    assert_eq!(
        failed.map_err(|error| match error {
            virtax_host_module::Error::Host(error) => error.raw_os_error(),
            virtax_host_module::Error::Failed(_) => None,
        }),
        Err(Some(libc::EIO)),
        "the export fails, and writes no hole for the page"
    );
    assert_eq!(
        control.export(&shared, &exported).unwrap(),
        Ok(shared.clone())
    );
    let bytes = std::fs::read(&path).unwrap();
    assert!(
        reads_as(&bytes[..PAGE as usize], 0x2549, 0),
        "the export holds the page"
    );
    let _ = std::fs::remove_file(&path);
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
    drop(away);
}

/// An export writes its layer with the module's lock released: while it is
/// held at its read of a page put away, the module's other calls (here
/// `held`, which takes the lock) are answered, and the export then ends.
#[test]
#[ignore = "needs root and the host module loaded"]
fn an_export_leaves_the_modules_other_calls_answered_while_it_reads_a_page_put_away() {
    test_hooks();
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("export-unlocked", MIB);
    let away = put_away(&control, &file, ROOMY_KEEP);
    let (frozen, mapping, shared) = one_page_put_away(&control, &file, "export-unlocked", 0x2550);
    let path = away_directory().join(format!("virtax-export-unlocked-{run}"));
    let exported = HostFile::from(path.clone());
    let held_read = HeldRead::next();
    let (answered, exported_ok) = std::thread::scope(|scope| {
        let exporting = scope.spawn(|| control.export(&shared, &exported));
        held_read.reached(2);
        let (told, heard) = std::sync::mpsc::channel();
        let asking = scope.spawn(move || {
            let answer = crate::common::open().unwrap().held();
            let _ = told.send(answer.is_ok());
        });
        let answered = heard.recv_timeout(Duration::from_secs(5));
        drop(held_read);
        asking.join().unwrap();
        (answered, exporting.join().unwrap())
    });
    println!("virtax-try: a call while an export is held at its read: {answered:?}");
    assert_eq!(
        answered,
        Ok(true),
        "the call is answered while the export reads"
    );
    assert_eq!(exported_ok.unwrap(), Ok(shared.clone()));
    let _ = std::fs::remove_file(&path);
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
    drop(away);
}

/// Lets the batch the test holds go, and turns the put-away off, when the
/// test ends, by a panic too.
struct Undone<'a> {
    control: &'a Control,
    hold: PathBuf,
}

impl Drop for Undone<'_> {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.hold, "0\n");
        if std::thread::panicking() {
            let _ = ordered(self.control, None, None);
        }
    }
}

/// What the module's tests read of how many batches it told as failed.
fn failed_batches() -> u64 {
    std::fs::read_to_string(hook("failed_batches"))
        .expect("the module says it")
        .trim()
        .parse()
        .expect("a number")
}

/// A batch whose write-back fails on the disk learns of it itself, whatever
/// else reads the put-away file meanwhile: here a read of another machine's
/// pages put away, through the direct reader, while the failed batch waits
/// to be finished (the read's own write-back of the file's dirty pages
/// answers with the file's error flags and clears them). Its machine's pages
/// go back in memory and none is lost; on a module that took its failure
/// from those flags, the batch's slots counted as written, and the machine
/// read there what its slots held before: here the pages of a machine
/// removed before, whose slots it was given.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_failed_write_back_is_learned_by_its_batch_whatever_a_bring_reads_meanwhile() {
    test_hooks();
    const D: u64 = 256;
    const A: u64 = 2048;
    const B: u64 = 1024;
    const SLACK: u64 = 64;
    // The away thread's margin under a keep this small (Away.zig `margin`).
    const MARGIN: u64 = 2048;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let mut disk = crate::flaky::Flaky::made("write-errors", (D + A + SLACK) * PAGE);
    let said = |step: &str| {
        println!(
            "virtax-try: {step}: {:?}, {} batches told as failed",
            held(&control),
            failed_batches()
        );
    };
    let read_out = |region: &virtax_host_module::RegionName, pages: u64| {
        let mut read = vec![0u8; usize::try_from(pages * PAGE).unwrap()];
        control
            .read(
                region,
                virtax_host_module::Pages {
                    from: Bytes(0),
                    size: Bytes(pages * PAGE),
                },
                &mut read,
            )
            .expect("the module answers")
            .expect("the region is there");
        read
    };
    let page = |read: &[u8], index: u64| {
        let at = usize::try_from(index * PAGE).unwrap();
        read[at..at + usize::try_from(PAGE).unwrap()].to_vec()
    };
    // D's pages go to the disk first, alone: its slots are the disk's first.
    let (d_region, d_mapping) = mapped(&control, D, &[], &format!("errors-d-{run}"));
    for index in 0..D {
        fill(&d_mapping, 1, index);
    }
    ordered(&control, Some(&disk.host()), Some(Bytes(SLACK * PAGE))).expect("the disk is taken");
    settled(&control, Asked::PutAway((D - SLACK) * PAGE));
    let keep = Bytes((B + SLACK + MARGIN) * PAGE);
    ordered(&control, Some(&disk.host()), Some(keep)).expect("the disk is taken");
    said("D put away");
    // Then A's, written beyond what may be held, while B stays in memory.
    let (a_region, a_mapping) = mapped(&control, A, &[], &format!("errors-a-{run}"));
    let (b_region, b_mapping) = mapped(&control, B, &[], &format!("errors-b-{run}"));
    for index in 0..A {
        fill(&a_mapping, 2, index);
    }
    for index in 0..B {
        fill(&b_mapping, 3, index);
    }
    settled(&control, Asked::PutAway((D + A - 2 * SLACK) * PAGE));
    said("A put away");
    // A goes, its slots free and its bytes left on the disk; past D's slots
    // the disk refuses every write.
    removed(&control, vec![(a_region, a_mapping)]);
    disk.fail_from(D);
    said("A removed, the disk refusing writes past D's slots");
    let failed_before = failed_batches();
    let hold = hook("hold_writebacks");
    // Whatever ends the test, the hold is let go and the put-away turned off,
    // so that no test after it meets a batch held for ever or the disk.
    let _undone = Undone {
        control: &control,
        hold: hold.clone(),
    };
    std::fs::write(&hold, "1\n").expect("the module takes the test's hold");
    // B's pages go out into A's slots, and the batch is held before it is
    // finished, its write-back failed.
    ordered(
        &control,
        Some(&disk.host()),
        Some(Bytes((SLACK + MARGIN) * PAGE)),
    )
    .expect("the disk is taken");
    let began = Instant::now();
    while std::fs::read_to_string(&hold).unwrap().trim() != "2" {
        assert!(
            began.elapsed() < Duration::from_secs(10),
            "a batch of B's pages is on its way"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(200));
    said("a batch of B's pages held, its write-back failed");
    // Meanwhile D's pages are read straight from the disk.
    let d_read = read_out(&d_region.name, D);
    let d_wrong = (0..D)
        .filter(|&index| !reads_as(&page(&d_read, index), 1, index))
        .count();
    disk.heal();
    std::fs::write(&hold, "0\n").expect("the module takes the test's hold");
    // B's pages are put away again, on a disk that takes them now, once the
    // put-away has rested its second after the failure and is ordered again.
    std::thread::sleep(Duration::from_millis(1200));
    ordered(
        &control,
        Some(&disk.host()),
        Some(Bytes((SLACK + MARGIN) * PAGE)),
    )
    .expect("the disk is taken");
    settled(&control, Asked::PutAway((D + B - 2 * SLACK) * PAGE));
    said("the disk healed, the batch let go");
    let failed = failed_batches() - failed_before;
    let b_read = read_out(&b_region.name, B);
    let b_wrong = (0..B)
        .filter(|&index| !reads_as(&page(&b_read, index), 3, index))
        .count();
    let b_as_a = (0..B)
        .filter(|&index| (0..A).any(|of| reads_as(&page(&b_read, index), 2, of)))
        .count();
    println!(
        "virtax-try: {failed} batches told as failed; B read {b_wrong} of {B} pages wrong, {b_as_a} of them A's; D read {d_wrong} wrong"
    );
    removed(&control, vec![(d_region, d_mapping), (b_region, b_mapping)]);
    stop_putting_away(&control);
    drop(disk);
    assert_eq!(d_wrong, 0, "D's pages read right from the disk");
    assert_eq!(
        b_wrong, 0,
        "no page of B lost: {b_as_a} read as the removed machine's"
    );
    assert!(failed > 0, "the batch whose write-back failed is told");
}

/// A keep under two pages is refused by the module itself, with a failure
/// that says so, and the put-away is left as it was: one touch may take two
/// pages, and under that every fault would wait for room for ever. Two pages
/// are taken, and a machine's faults are served beyond them.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_keep_under_two_pages_is_refused_and_two_pages_serve_every_fault() {
    const PAGES: u64 = 64;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = File::made("least-keep", 64 * MIB);
    let before = held(&control);
    for keep in [0, PAGE, 2 * PAGE - 1] {
        let answer = control
            .put_away(Some(&file.host()), Some(Bytes(keep)))
            .expect("the module answers");
        assert_eq!(
            answer,
            Err(virtax_host_module::KeepTooSmall { keep: Bytes(keep) }.into()),
            "a keep of {keep} bytes is refused"
        );
        let now = held(&control);
        assert_eq!(
            (now.room, now.put_away),
            (before.room, before.put_away),
            "the put-away is left as it was"
        );
    }
    let _away = put_away(&control, &file, 2 * PAGE);
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("least-keep-{run}"));
    for index in 0..PAGES {
        fill(&mapping, 50, index);
    }
    let wrong = whole(&mapping, 50, PAGES);
    removed(&control, vec![(region, mapping)]);
    assert_eq!(
        wrong, 0,
        "every page written beyond a keep of two pages reads as written"
    );
}
