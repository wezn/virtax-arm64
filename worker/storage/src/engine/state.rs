use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::mem::DropGuard;
use std::path::PathBuf;
use std::sync::PoisonError;

use super::EngineError;
use super::cluster::{AnyLayer, PointId, SeenFile, Told};
use super::engine::Engine;
use super::format::{AssetsPart, BLOCK, BLOCK_U64, SegmentKind, StateHeader, data_crc, tag};
use super::pin::Said;
use super::place::{PoolPlace, Stream, flush_all};
use super::store::escaped;

const MAX_STATE: u64 = 1 << 30;
const TRIES: u32 = 3;

impl Engine {
    pub fn keep_state(&self, point: &PointId, state: &[u8]) -> Result<(), EngineError> {
        self.keep_state_seeing(point, state, None)
    }

    /// Counts a keep of `point` under way until the guard it answers is
    /// dropped.
    pub(super) fn keeping_on<'a>(
        &'a self,
        point: &'a PointId,
    ) -> Result<DropGuard<&'a PointId, impl FnOnce(&'a PointId) + 'a>, EngineError> {
        *self
            .keeping
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .entry(point.clone())
            .or_default() += 1;
        Ok(DropGuard::new(point, |point| {
            let mut keeping = self.keeping.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(count) = keeping.get_mut(point) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    keeping.remove(point);
                }
            }
        }))
    }

    /// Keeps `point`'s state in the pool and, beside it, the assets the
    /// state was taken on, with the blocks of zeros they hold left out.
    pub fn keep_state_seeing(
        &self,
        point: &PointId,
        state: &[u8],
        seen: Option<&SeenFile>,
    ) -> Result<(), EngineError> {
        let started = std::time::Instant::now();
        let any = AnyLayer::State(point.clone());
        let _keeping = self.keeping_on(point)?;
        let len = state.len() as u64;
        if len > MAX_STATE {
            return Err(EngineError::Invalid(format!(
                "the state of point {point} is {len} bytes, more than the {MAX_STATE} a state may be"
            )));
        }
        let segments = self.shared.cluster.state_to_write(point)?;
        let found = self.shared.find(&any, &segments)?;
        if found.sealed > 0 || found.held_elsewhere > 0 {
            return match self.read_state(point, &found.state) {
                Ok(kept) if kept == state => {
                    self.shared.kept_gone_before(&any, "kept")?;
                    self.shared.tell(Told::Kept {
                        point: point.clone(),
                        of: None,
                    });
                    Ok(())
                }
                Ok(_) | Err(_) => Err(EngineError::Invalid(format!(
                    "point {point} has another state in the pool already"
                ))),
            };
        }
        let assets = seen.map(|seen| self.seen_packed.packed(seen)).transpose()?;
        let state_bytes = len.next_multiple_of(BLOCK_U64);
        let assets_bytes = assets.as_ref().map_or(0, |(_, bytes)| bytes.len() as u64);
        let layout = self.state_layout();
        let mut strays = found.stray_places(&self.shared.pools)?;
        let knows_all = found.state.is_empty();
        let mut places = found.state;
        for ordinal in 0..layout.segments_for(BLOCK_U64 + state_bytes + assets_bytes) {
            if let Entry::Vacant(vacant) = places.entry(ordinal) {
                let place = match strays.pop() {
                    Some(stray) => {
                        match self.shared.pools.retake(
                            stray.clone(),
                            SegmentKind::State,
                            ordinal,
                            &any,
                        ) {
                            Ok(place) => place,
                            Err(error) => {
                                strays.push(stray);
                                return Err(error);
                            }
                        }
                    }
                    None => {
                        let segment = self.shared.segment_written_once(any.clone())?;
                        let granted = self.shared.pools.place(&segment)?;
                        match self.shared.take(segment, SegmentKind::State, ordinal, &any) {
                            Ok(place) => place,
                            Err(error) => {
                                strays.push(granted);
                                return Err(error);
                            }
                        }
                    }
                };
                vacant.insert(place);
            }
        }
        let mut stream = StateHeader {
            tag: tag(point.as_str()),
            len,
            crc: data_crc(state),
            assets: assets.as_ref().map(|(part, _)| *part),
        }
        .encode();
        stream.extend_from_slice(state);
        stream.resize(stream.len().next_multiple_of(BLOCK), 0);
        if let Some((_, bytes)) = &assets {
            stream.extend_from_slice(bytes);
        }
        let all: Vec<&PoolPlace> = places.values().collect();
        let mut tries = 0;
        loop {
            let mark = self.shared.pools.mark();
            let written = layout
                .write(&places, 0, &stream, SegmentKind::State)
                .and_then(|()| flush_all(&all, mark).map_err(EngineError::from));
            match written {
                Ok(()) => break,
                Err(EngineError::Pool(failure)) if tries < TRIES => {
                    tracing::warn!(%point, %failure, "a point's state was not made safe; writing it again");
                    tries += 1;
                }
                Err(error) => return Err(error),
            }
        }
        tracing::info!(%point, bytes = len, assets = ?seen.map(|seen| &seen.assets), assets_bytes, segments = places.len(), took = ?started.elapsed(), "a point's state is in the pool");
        let asked = match self.shared.cluster.state_to_write(point) {
            Ok(segments) => Some(segments),
            Err(error) => {
                tracing::warn!(%point, %error, "the places held for a point's state are not known again: only those its writing did not use are given back");
                None
            }
        };
        self.give_back_unwritten(&any, asked, &places, &strays);
        let of = knows_all.then(|| {
            places
                .values()
                .map(|place| (place.name.clone(), place.at))
                .collect()
        });
        self.shared.kept_gone_before(&any, "kept")?;
        self.shared.tell(Told::Kept {
            point: point.clone(),
            of,
        });
        Ok(())
    }

    pub fn fetch_state(&self, point: &PointId) -> Result<Vec<u8>, EngineError> {
        Ok(self.fetch_state_seeing(point, false)?.0)
    }

    /// Brings `point`'s state from the pool and, when `seen`, the assets it
    /// was taken on as well, as a file on this worker.
    pub fn fetch_state_seeing(
        &self,
        point: &PointId,
        seen: bool,
    ) -> Result<(Vec<u8>, Option<SeenFile>), EngineError> {
        let any = AnyLayer::State(point.clone());
        let (state, header, mut places) = match self.local_state(point) {
            Some((state, header)) => (state, header, None),
            None => {
                let segments = self.shared.cluster.state(point)?;
                let found = self.shared.find(&any, &segments)?;
                let (state, header) = self.read_state_with(point, &found.state)?;
                (state, header, Some(found.state))
            }
        };
        let seen = match (seen, header.assets) {
            (true, Some(part)) => Some(match self.assets_here(point, &part)? {
                Some(seen) => seen,
                None => {
                    let places = match places.take() {
                        Some(places) => places,
                        None => {
                            let segments = self.shared.cluster.state(point)?;
                            self.shared.find(&any, &segments)?.state
                        }
                    };
                    self.read_assets(point, &places, &header, &part)?
                }
            }),
            (true, None) => {
                tracing::info!(%point, "the point's state names no assets kept beside it");
                None
            }
            (false, _) => None,
        };
        tracing::info!(%point, bytes = state.len(), assets = ?seen.as_ref().map(|seen| &seen.assets), "a point's state was brought from the pool");
        self.shared.tell(Told::Fetched {
            point: point.clone(),
            state: state.clone(),
            seen: seen.clone(),
        });
        Ok((state, seen))
    }

    fn read_assets(
        &self,
        point: &PointId,
        places: &BTreeMap<u32, PoolPlace>,
        header: &StateHeader,
        part: &AssetsPart,
    ) -> Result<SeenFile, EngineError> {
        let (name, directory, file) = self.assets_file(point, part)?;
        // One making of these assets at a time: one that waited finds them
        // made.
        self.seen_here.with_door(&name, || {
            self.make_assets(point, places, header, part, &name, &directory, &file)
        })
    }

    /// Makes the assets `part` names from the pool as `file`, under their
    /// door, unless they are here already. What is unpacked is hashed as it
    /// is written and renamed into place only if the hash is the name: the
    /// pool's copy is never taken as the assets only because its checksum
    /// matches what was packed. A copy of the pool refused once is refused
    /// again without being read.
    #[allow(clippy::too_many_arguments)]
    fn make_assets(
        &self,
        point: &PointId,
        places: &BTreeMap<u32, PoolPlace>,
        header: &StateHeader,
        part: &AssetsPart,
        name: &str,
        directory: &std::path::Path,
        file: &std::path::Path,
    ) -> Result<SeenFile, EngineError> {
        let any = AnyLayer::State(point.clone());
        if let Some(here) = self.assets_here_under_door(point, name, file) {
            return Ok(here);
        }
        if let Some(why) = self.seen_here.refused(name, part) {
            return Err(EngineError::Corrupt(any, why));
        }
        let (at, end, len) = assets_span(header, part).ok_or_else(|| {
            EngineError::Corrupt(
                any.clone(),
                "the assets beside it say they reach past what a state may hold".to_owned(),
            )
        })?;
        let layout = self.state_layout();
        let wanted = layout.segments_for(end);
        if (0..wanted).any(|ordinal| !places.contains_key(&ordinal)) {
            return Err(EngineError::NotWhole(any));
        }
        // Bounded by the segments the state holds, each of them there.
        let mut bytes = vec![0; len];
        layout.read(places, at, &mut bytes)?;
        if data_crc(&bytes) != part.crc {
            return Err(EngineError::Corrupt(
                any,
                "the assets beside it do not match their checksum".to_owned(),
            ));
        }
        match unpacked(&bytes, name, directory, file) {
            Ok(()) => {}
            Err(source) if source.kind() == std::io::ErrorKind::InvalidData => {
                let why = format!("the pool's copy of the assets beside it: {source}");
                tracing::error!(%point, assets = %name, %why, "the assets a state was taken on cannot be made from the pool");
                self.seen_here.refuse(name, part, &why);
                return Err(EngineError::Corrupt(any, why));
            }
            Err(source) => {
                return Err(EngineError::Io {
                    what: format!("writing the assets {name} into {}", directory.display()),
                    source,
                });
            }
        }
        // Renamed into place only once its hash was found to be its name.
        self.seen_here.check(name);
        Ok(SeenFile {
            assets: name.to_owned(),
            file: file.to_path_buf(),
        })
    }

    /// The name of the assets `part` names, the directory the assets seen
    /// here are in, and their file there.
    fn assets_file(
        &self,
        point: &PointId,
        part: &AssetsPart,
    ) -> Result<(String, PathBuf, PathBuf), EngineError> {
        let name = std::str::from_utf8(&part.name)
            .ok()
            .filter(|name| name.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .ok_or_else(|| {
                EngineError::Corrupt(
                    AnyLayer::State(point.clone()),
                    "the assets beside it are named wrongly".to_owned(),
                )
            })?
            .to_owned();
        let directory = self.shared.memory_root.with_file_name("seen");
        let file = directory.join(format!("{name}.assets"));
        Ok((name, directory, file))
    }

    /// The assets `part` names, when they are on this worker already and
    /// hold what their name says: a file is never taken as them only
    /// because it is there. Each is read whole for its hash once in this
    /// engine's life, under its door (the first time it is asked for, unless
    /// it was made here, hashed as it was written); one that does not hold
    /// what its name says, or cannot be read, is none, and is made again
    /// from the pool over it.
    fn assets_here(
        &self,
        point: &PointId,
        part: &AssetsPart,
    ) -> Result<Option<SeenFile>, EngineError> {
        let (name, _, file) = self.assets_file(point, part)?;
        if !file.exists() {
            return Ok(None);
        }
        if self.seen_here.checked(&name) {
            return Ok(Some(SeenFile { assets: name, file }));
        }
        Ok(self
            .seen_here
            .with_door(&name, || self.assets_here_under_door(point, &name, &file)))
    }

    /// [`Self::assets_here`], its door held. A file whose hash was found
    /// wrong is not read again while it is the same file (its inode, length
    /// and time of change).
    fn assets_here_under_door(
        &self,
        point: &PointId,
        name: &str,
        file: &std::path::Path,
    ) -> Option<SeenFile> {
        let here = || SeenFile {
            assets: name.to_owned(),
            file: file.to_path_buf(),
        };
        if !file.exists() {
            return None;
        }
        if self.seen_here.checked(name) {
            return Some(here());
        }
        let key = FileKey::of(file);
        if key.is_some() && self.seen_here.wrong(name) == key {
            return None;
        }
        self.seen_here
            .hashed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match holds_named(file, name) {
            Ok(true) => {
                self.seen_here.check(name);
                Some(here())
            }
            Ok(false) => {
                tracing::warn!(%point, assets = %name, file = %file.display(), "this worker's copy of the assets a state was taken on does not hold what its name says: it is made again from the pool");
                self.seen_here.found_wrong(name, key);
                None
            }
            Err(error) => {
                tracing::warn!(%point, assets = %name, file = %file.display(), %error, "this worker's copy of the assets a state was taken on cannot be read: it is made again from the pool");
                self.seen_here.found_wrong(name, key);
                None
            }
        }
    }

    fn pinned_state_file(&self, point: &PointId) -> PathBuf {
        self.pinned_states_dir().join(escaped(point.as_str()))
    }

    /// `point`'s state as its pin keeps it on this worker, when it is
    /// pinned and its copy here reads whole.
    fn local_state(&self, point: &PointId) -> Option<(Vec<u8>, StateHeader)> {
        if !self.is_state_pinned(point) {
            return None;
        }
        let bytes = std::fs::read(self.pinned_state_file(point)).ok()?;
        let header = StateHeader::decode(bytes.get(..BLOCK)?).ok()?;
        if header.tag != tag(point.as_str()) || header.len > MAX_STATE {
            return None;
        }
        let state = bytes.get(BLOCK..BLOCK + usize::try_from(header.len).ok()?)?;
        (data_crc(state) == header.crc).then(|| (state.to_vec(), header))
    }

    /// Whether pinned `point`'s state is whole here: itself, and the assets
    /// it was taken on.
    pub(super) fn pinned_state_here(&self, point: &PointId) -> bool {
        self.local_state(point)
            .is_some_and(|(_, header)| match header.assets {
                Some(part) => self
                    .assets_here(point, &part)
                    .is_ok_and(|here| here.is_some()),
                None => true,
            })
    }

    /// Brings pinned `point`'s state, and the assets it was taken on, from
    /// the pool to this worker's disk, unless the disk is tight; answers how
    /// far it is.
    pub(super) fn bring_pinned_state(&self, point: &PointId) -> Said {
        if self.pinned_state_here(point) {
            return Said::WHOLE;
        }
        match self.fetch_pinned_state(point) {
            Ok(said) => said,
            Err(error) => {
                tracing::info!(%point, %error, "a pinned point's state did not come");
                Said::COMING
            }
        }
    }

    fn fetch_pinned_state(&self, point: &PointId) -> Result<Said, EngineError> {
        let any = AnyLayer::State(point.clone());
        let segments = self.shared.cluster.state(point)?;
        let places = self.shared.find(&any, &segments)?.state;
        let header = self.read_state_header(point, &places)?;
        let assets = match header.assets {
            Some(part) if self.assets_here(point, &part)?.is_none() => {
                assets_span(&header, &part).ok_or_else(|| {
                    EngineError::Corrupt(
                        any.clone(),
                        "the assets beside it say they reach past what a state may hold".to_owned(),
                    )
                })?;
                part.len
            }
            Some(_) | None => 0,
        };
        let need = BLOCK_U64 + header.len.next_multiple_of(BLOCK_U64) + assets;
        if !self.room_for(need) {
            return Ok(Said {
                whole: false,
                lacks: need,
            });
        }
        let (state, header) = virtax_pool::in_background(|| self.read_state_with(point, &places))?;
        if let Some(part) = header.assets
            && self.assets_here(point, &part)?.is_none()
        {
            virtax_pool::in_background(|| self.read_assets(point, &places, &header, &part))?;
        }
        let file = self.pinned_state_file(point);
        let mut kept = header.encode();
        kept.extend_from_slice(&state);
        write_whole(&file, &kept).map_err(|source| EngineError::Io {
            what: format!(
                "keeping the pinned state of point {point} in {}",
                file.display()
            ),
            source,
        })?;
        if !self.is_state_pinned(point) {
            self.unpin_state(point);
            return Ok(Said::COMING);
        }
        Ok(Said::WHOLE)
    }

    /// Lets go of the copy of `point`'s state its pin kept here; the assets
    /// it was taken on stay, as every assets seen here do.
    pub(super) fn unpin_state(&self, point: &PointId) {
        let file = self.pinned_state_file(point);
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%point, file = %file.display(), %error, "an unpinned state's copy was not removed")
            }
        }
    }

    fn state_layout(&self) -> Stream {
        Stream {
            segment: self.shared.segment,
        }
    }

    fn read_state(
        &self,
        point: &PointId,
        places: &BTreeMap<u32, PoolPlace>,
    ) -> Result<Vec<u8>, EngineError> {
        Ok(self.read_state_with(point, places)?.0)
    }

    fn read_state_header(
        &self,
        point: &PointId,
        places: &BTreeMap<u32, PoolPlace>,
    ) -> Result<StateHeader, EngineError> {
        let not_whole = || EngineError::NotWhole(AnyLayer::State(point.clone()));
        if !places.contains_key(&0) {
            return Err(not_whole());
        }
        let mut head = vec![0; BLOCK];
        self.state_layout().read(places, 0, &mut head)?;
        let header = StateHeader::decode(&head).map_err(|_| not_whole())?;
        if header.tag != tag(point.as_str()) || header.len > MAX_STATE {
            return Err(not_whole());
        }
        Ok(header)
    }

    fn read_state_with(
        &self,
        point: &PointId,
        places: &BTreeMap<u32, PoolPlace>,
    ) -> Result<(Vec<u8>, StateHeader), EngineError> {
        let any = AnyLayer::State(point.clone());
        let not_whole = || EngineError::NotWhole(any.clone());
        let header = self.read_state_header(point, places)?;
        let layout = self.state_layout();
        let wanted = layout.segments_for(BLOCK_U64 + header.len);
        if (0..wanted).any(|ordinal| !places.contains_key(&ordinal)) {
            return Err(not_whole());
        }
        let mut state = vec![0; header.len.next_multiple_of(BLOCK_U64) as usize];
        layout.read(places, BLOCK_U64, &mut state)?;
        state.truncate(header.len as usize);
        if data_crc(&state) != header.crc {
            return Err(EngineError::Corrupt(
                any,
                "it does not match its checksum".to_owned(),
            ));
        }
        Ok((state, header))
    }
}

const PACKED: &[u8; 4] = b"VXAS";
const EXTENT: usize = 16;

fn io_error(what: String) -> impl FnOnce(std::io::Error) -> EngineError {
    move |source| EngineError::Io { what, source }
}

/// The parts of a file that hold data, by asking the file system where its
/// holes are; the whole file when it cannot say.
fn extents(file: &std::fs::File, len: u64) -> Vec<(u64, u64)> {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    let mut found = Vec::new();
    let mut at = 0u64;
    while at < len {
        // SAFETY: lseek takes a descriptor this function borrows and no pointer.
        let data = unsafe { libc::lseek(fd, at as libc::off_t, libc::SEEK_DATA) };
        if data < 0 {
            if std::io::Error::last_os_error().raw_os_error() == Some(libc::ENXIO) {
                break;
            }
            return vec![(0, len)];
        }
        // SAFETY: as above.
        let hole = unsafe { libc::lseek(fd, data, libc::SEEK_HOLE) };
        if hole < 0 {
            return vec![(0, len)];
        }
        let (data, hole) = (data as u64, (hole as u64).min(len));
        if hole > data {
            found.push((data, hole - data));
        }
        at = hole.max(data + 1);
    }
    found
}

/// The most bytes of packed assets kept for reuse, on a host with memory to
/// spare for them (see [`packed_most`]), and how long one is kept unused:
/// the assets a worker's machines run on are few, and many points and
/// hibernations are taken on each.
const PACKED_MOST: u64 = 512 << 20;

/// What may be kept of packed assets on this host: [`PACKED_MOST`], or a
/// sixty-fourth of the host's memory where that is less. The storage server
/// is the last program the kernel ends when the host runs out of memory, so
/// what it keeps beyond its need is kept small.
fn packed_most() -> u64 {
    let total = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|meminfo| {
            meminfo
                .lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))
                .and_then(|rest| rest.trim().strip_suffix("kB"))
                .and_then(|kib| kib.trim().parse::<u64>().ok())
        })
        .map(|kib| kib.saturating_mul(1024));
    total.map_or(PACKED_MOST, |total| (total / 64).min(PACKED_MOST))
}
const PACKED_IDLE: std::time::Duration = std::time::Duration::from_secs(600);

/// What [`packed`] made of the seen files lately, each reused while the file
/// is the very one it was made of: the same assets name, the same file (its
/// device and inode), and the same size and times. At most [`PACKED_MOST`]
/// bytes, the least lately used let go first, and none kept [`PACKED_IDLE`]
/// past its last use.
pub(super) struct SeenPacked {
    held: std::sync::Mutex<Vec<Packed>>,
    /// The most bytes kept: [`PACKED_MOST`].
    most: u64,
    /// How many times a seen file was packed: for a test.
    packs: std::sync::atomic::AtomicU64,
}

struct Packed {
    of: SeenKey,
    part: AssetsPart,
    bytes: std::sync::Arc<[u8]>,
    used: std::time::Instant,
}

/// What a seen file is, as far as its packing goes.
#[derive(Clone, PartialEq, Eq, Debug)]
struct SeenKey {
    assets: String,
    file: PathBuf,
    dev: u64,
    ino: u64,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl SeenKey {
    fn of(seen: &SeenFile) -> Result<Self, EngineError> {
        use std::os::unix::fs::MetadataExt;
        let found = std::fs::metadata(&seen.file).map_err(io_error(format!(
            "reading the assets {}",
            seen.file.display()
        )))?;
        Ok(Self {
            assets: seen.assets.clone(),
            file: seen.file.clone(),
            dev: found.dev(),
            ino: found.ino(),
            len: found.len(),
            modified: (found.mtime(), found.mtime_nsec()),
            changed: (found.ctime(), found.ctime_nsec()),
        })
    }
}

impl Default for SeenPacked {
    fn default() -> Self {
        Self {
            held: std::sync::Mutex::default(),
            most: packed_most(),
            packs: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

impl SeenPacked {
    /// `seen` packed as the pool keeps it: made again only when the file is
    /// not the one last packed. Packed with no lock held, so that one keep
    /// does not wait for another's packing.
    pub(super) fn packed(
        &self,
        seen: &SeenFile,
    ) -> Result<(AssetsPart, std::sync::Arc<[u8]>), EngineError> {
        let of = SeenKey::of(seen)?;
        let now = std::time::Instant::now();
        {
            let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
            held.retain(|kept| now.duration_since(kept.used) < PACKED_IDLE);
            if let Some(kept) = held.iter_mut().find(|kept| kept.of == of) {
                kept.used = now;
                return Ok((kept.part, std::sync::Arc::clone(&kept.bytes)));
            }
        }
        self.packs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (part, bytes) = packed(seen)?;
        let bytes: std::sync::Arc<[u8]> = bytes.into();
        // Kept only if the file did not change while it was read, and fits.
        if SeenKey::of(seen).ok().as_ref() == Some(&of) && bytes.len() as u64 <= self.most {
            let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
            // What was packed of this path before is of another file now.
            held.retain(|kept| kept.of.file != of.file);
            held.push(Packed {
                of,
                part,
                bytes: std::sync::Arc::clone(&bytes),
                used: std::time::Instant::now(),
            });
            held.sort_by_key(|kept| std::cmp::Reverse(kept.used));
            let mut total = 0u64;
            held.retain(|kept| {
                total += kept.bytes.len() as u64;
                total <= self.most
            });
        }
        Ok((part, bytes))
    }

    /// The most bytes kept, as this host allows.
    pub(super) fn most(&self) -> u64 {
        self.most
    }

    /// How many bytes of packed assets are kept now.
    pub(super) fn held(&self) -> u64 {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|kept| kept.bytes.len() as u64)
            .sum()
    }

    /// Lets go of what has not been used for [`PACKED_IDLE`]: called on the
    /// room keeper's turn, so that nothing is held long after the last keep.
    pub(super) fn let_go_idle(&self) {
        self.let_go_idle_at(std::time::Instant::now());
    }

    fn let_go_idle_at(&self, now: std::time::Instant) {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|kept| now.saturating_duration_since(kept.used) < PACKED_IDLE);
    }

    /// How many times a seen file was packed, and how many bytes are kept:
    /// for a test.
    #[cfg(test)]
    pub(super) fn counts(&self) -> (u64, u64) {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        (
            self.packs.load(std::sync::atomic::Ordering::Relaxed),
            held.iter().map(|kept| kept.bytes.len() as u64).sum(),
        )
    }
}

/// A file as the pool keeps it: its length, where its data is, then that
/// data, with its holes and its pages of zeros left out. Kept under the name
/// its vmm gave it, which is not hashed here: the assets are checked against
/// their name where they are read to be used, as [`unpacked`] makes them
/// from the pool and as [`Engine::assets_here`] first uses a file here, so a
/// packing kept under a name it does not hold is never used as that name.
fn packed(seen: &SeenFile) -> Result<(AssetsPart, Vec<u8>), EngineError> {
    use std::os::unix::fs::FileExt;
    let reading = || format!("reading the assets {}", seen.file.display());
    let name: [u8; 64] = seen
        .assets
        .as_bytes()
        .try_into()
        .map_err(|_| EngineError::Invalid(format!("{:?} does not name assets", seen.assets)))?;
    let file = std::fs::File::open(&seen.file).map_err(io_error(reading()))?;
    let len = file.metadata().map_err(io_error(reading()))?.len();
    let mut data = Vec::new();
    let mut extents: Vec<(u64, u64)> = Vec::new();
    for (at, length) in self::extents(&file, len) {
        let mut read = vec![0; length as usize];
        file.read_exact_at(&mut read, at)
            .map_err(io_error(reading()))?;
        for (index, page) in read.chunks(BLOCK).enumerate() {
            if page.iter().all(|byte| *byte == 0) {
                continue;
            }
            let start = at + (index * BLOCK) as u64;
            match extents.last_mut() {
                Some((from, length)) if *from + *length == start => *length += page.len() as u64,
                _ => extents.push((start, page.len() as u64)),
            }
            data.extend_from_slice(page);
        }
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(PACKED);
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(&(extents.len() as u64).to_le_bytes());
    for (at, length) in &extents {
        bytes.extend_from_slice(&at.to_le_bytes());
        bytes.extend_from_slice(&length.to_le_bytes());
    }
    bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
    bytes.extend_from_slice(&data);
    bytes.resize(bytes.len().next_multiple_of(BLOCK), 0);
    let part = AssetsPart {
        name,
        len: bytes.len() as u64,
        crc: data_crc(&bytes),
    };
    Ok((part, bytes))
}

/// The assets seen here found to hold what their names say in this
/// engine's life, those found not to (by the file they were then), the
/// pool's copies refused, and a door a name for looking at them and making
/// them.
#[derive(Default)]
pub struct SeenHere {
    checked: std::sync::Mutex<std::collections::BTreeSet<String>>,
    wrong: std::sync::Mutex<BTreeMap<String, FileKey>>,
    refused: std::sync::Mutex<BTreeMap<String, (u64, u32, String)>>,
    doors: std::sync::Mutex<BTreeMap<String, std::sync::Arc<std::sync::Mutex<()>>>>,
    /// How many times a copy here was read whole for its hash.
    hashed: std::sync::atomic::AtomicU64,
}

/// A file as it is now: its inode, length and time of change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileKey {
    ino: u64,
    len: u64,
    changed: (i64, i64),
}

impl FileKey {
    fn of(file: &std::path::Path) -> Option<Self> {
        use std::os::unix::fs::MetadataExt as _;
        let metadata = std::fs::metadata(file).ok()?;
        Some(Self {
            ino: metadata.ino(),
            len: metadata.len(),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }
}

impl SeenHere {
    fn checked(&self, name: &str) -> bool {
        self.checked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(name)
    }

    fn check(&self, name: &str) {
        self.wrong
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        self.checked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned());
    }

    /// The file `name` was when its hash was last found wrong.
    fn wrong(&self, name: &str) -> Option<FileKey> {
        self.wrong
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .copied()
    }

    fn found_wrong(&self, name: &str, key: Option<FileKey>) {
        if let Some(key) = key {
            self.wrong
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(name.to_owned(), key);
        }
    }

    /// Why the pool's copy `part` of the assets `name` was refused, if it
    /// was: the same copy (its length and checksum) is not read again.
    fn refused(&self, name: &str, part: &AssetsPart) -> Option<String> {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .filter(|(len, crc, _)| (*len, *crc) == (part.len, part.crc))
            .map(|(_, _, why)| why.clone())
    }

    fn refuse(&self, name: &str, part: &AssetsPart, why: &str) {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), (part.len, part.crc, why.to_owned()));
    }

    /// Runs `run` behind the door of the assets `name`, one at a time a
    /// name; the door is let go once no one holds or waits for it.
    fn with_door<T>(&self, name: &str, run: impl FnOnce() -> T) -> T {
        let door = std::sync::Arc::clone(
            self.doors
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(name.to_owned())
                .or_default(),
        );
        let ran = {
            let _in = door.lock().unwrap_or_else(PoisonError::into_inner);
            run()
        };
        let mut doors = self.doors.lock().unwrap_or_else(PoisonError::into_inner);
        if std::sync::Arc::strong_count(&door) == 2 {
            doors.remove(name);
        }
        ran
    }

    #[cfg(feature = "testing")]
    pub(super) fn hashed(&self) -> u64 {
        self.hashed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many doors are held: for a test.
    #[cfg(test)]
    fn doors(&self) -> usize {
        self.doors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// The SHA-256 of a file given as its data in order, each part at where it
/// is, what lies between them and after the last zeros: a file with holes,
/// as the vmm reads it.
#[derive(Default)]
struct ZerosBetween {
    hash: sha2::Sha256,
    at: u64,
}

impl ZerosBetween {
    const ZEROS: [u8; 1 << 16] = [0; 1 << 16];

    fn zeros_to(&mut self, to: u64) {
        use sha2::Digest as _;
        while self.at < to {
            let length = (to - self.at).min(Self::ZEROS.len() as u64) as usize;
            self.hash.update(&Self::ZEROS[..length]);
            self.at += length as u64;
        }
    }

    /// `bytes` at `at`, which is not before what came before.
    fn data(&mut self, at: u64, bytes: &[u8]) {
        use sha2::Digest as _;
        self.zeros_to(at);
        self.hash.update(bytes);
        self.at += bytes.len() as u64;
    }

    /// Where the next part may begin.
    fn at(&self) -> u64 {
        self.at
    }

    /// The name of a file `len` long with what was given in it.
    fn named(mut self, len: u64) -> String {
        use sha2::Digest as _;
        self.zeros_to(len);
        self.hash
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

/// Whether `file` holds what the assets `name` are: its SHA-256, as the
/// vmm reads it, is the name.
fn holds_named(file: &std::path::Path, name: &str) -> std::io::Result<bool> {
    use sha2::Digest as _;
    use std::io::Read as _;
    let mut read = std::fs::File::open(file)?;
    let mut hash = sha2::Sha256::new();
    let mut chunk = vec![0; 1 << 20];
    loop {
        let length = read.read(&mut chunk)?;
        if length == 0 {
            break;
        }
        hash.update(&chunk[..length]);
    }
    let found: String = hash
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(found == name)
}

/// Where the assets beside a state begin and end in its stream, and their
/// length: None when they would reach past the end of a stream, which no
/// keep writes.
fn assets_span(header: &StateHeader, part: &AssetsPart) -> Option<(u64, u64, usize)> {
    let at = BLOCK_U64 + header.len.next_multiple_of(BLOCK_U64);
    let end = at.checked_add(part.len)?;
    Some((at, end, usize::try_from(part.len).ok()?))
}

/// A file beside `file`, in `directory`, that no other making of a file in
/// this process names, made new: two makings of one file at once each
/// write their own, and the last renamed over `file` is whole.
fn making_beside(
    directory: &std::path::Path,
    file: &std::path::Path,
) -> std::io::Result<(std::path::PathBuf, std::fs::File)> {
    static MADE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let making = directory.join(format!(
        ".{}.{}.{}",
        std::process::id(),
        MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        tag(&file.display().to_string())
    ));
    let out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&making)?;
    Ok((making, out))
}

/// Writes `bytes` as `file` whole: aside, synced, then renamed over it.
fn write_whole(file: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let directory = file
        .parent()
        .ok_or_else(|| std::io::Error::other("no directory"))?;
    std::fs::create_dir_all(directory)?;
    let (making, mut out) = making_beside(directory, file)?;
    let written = out
        .write_all(bytes)
        .and_then(|()| out.sync_all())
        .and_then(|()| std::fs::rename(&making, file))
        .inspect(|()| crate::durable::synced(file));
    if written.is_err() {
        let _ = std::fs::remove_file(&making);
    }
    written
}

/// Writes the packed assets `bytes` as `file`, renamed into place only if
/// what it holds hashes to `name`. Damaged bytes, or ones that do not hold
/// what the name says, are an error of kind InvalidData, and make nothing.
fn unpacked(
    bytes: &[u8],
    name: &str,
    directory: &std::path::Path,
    file: &std::path::Path,
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let damaged = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "the assets kept in the pool are damaged",
        )
    };
    if bytes.get(..4) != Some(PACKED.as_slice()) {
        return Err(damaged());
    }
    let number = |at: usize| -> std::io::Result<u64> {
        Ok(u64::from_le_bytes(
            bytes
                .get(at..at + 8)
                .ok_or_else(damaged)?
                .try_into()
                .expect("eight bytes"),
        ))
    };
    let len = number(4)?;
    let count = usize::try_from(number(12)?).map_err(|_| damaged())?;
    let table = 20usize
        .checked_add(count.checked_mul(EXTENT).ok_or_else(damaged)?)
        .ok_or_else(damaged)?;
    if table > bytes.len() {
        return Err(damaged());
    }
    std::fs::create_dir_all(directory)?;
    let (making, out) = making_beside(directory, file)?;
    let mut from = table.next_multiple_of(BLOCK);
    let mut hash = ZerosBetween::default();
    let written = (|| {
        for index in 0..count {
            let at = number(20 + index * EXTENT)?;
            let length = usize::try_from(number(28 + index * EXTENT)?).map_err(|_| damaged())?;
            let to = from.checked_add(length).ok_or_else(damaged)?;
            let data = bytes.get(from..to).ok_or_else(damaged)?;
            if at < hash.at() || at.checked_add(length as u64).is_none_or(|end| end > len) {
                return Err(damaged());
            }
            hash.data(at, data);
            out.write_all_at(data, at)?;
            from = to;
        }
        if hash.named(len) != name {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "they do not hold what their name says",
            ));
        }
        out.set_len(len)?;
        out.sync_all()
    })();
    match written {
        Ok(()) => std::fs::rename(&making, file).inspect(|()| crate::durable::synced(file)),
        Err(error) => {
            let _ = std::fs::remove_file(&making);
            Err(error)
        }
    }
}

#[cfg(test)]
mod seen_packed_tests {
    use super::*;

    const ASSETS: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    /// The name of assets holding `bytes`, as the vmm names them.
    fn named(bytes: &[u8]) -> String {
        let mut hash = ZerosBetween::default();
        hash.data(0, bytes);
        hash.named(bytes.len() as u64)
    }

    fn seen_at(dir: &std::path::Path, name: &str, data: &[u8]) -> SeenFile {
        let file = dir.join(name);
        std::fs::write(&file, data).expect("the assets");
        SeenFile {
            assets: named(data),
            file,
        }
    }

    fn data(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|at| seed.wrapping_add((at / 4096) as u8) | 1)
            .collect()
    }

    /// A seen file is packed once and its packing reused by the keeps that
    /// follow, as the pool would have it packed again.
    #[test]
    fn a_seen_file_is_packed_once_for_every_keep_on_it() {
        let dir = tempfile::tempdir().expect("a directory");
        let seen = seen_at(dir.path(), "a.assets", &data(3, 1 << 20));
        let cache = SeenPacked::default();
        let (part, first) = cache.packed(&seen).expect("packed");
        let (again, second) = cache.packed(&seen).expect("packed again");
        assert!(std::sync::Arc::ptr_eq(&first, &second), "the same bytes");
        assert_eq!(part, again);
        assert_eq!(cache.counts().0, 1, "packed once");
        let (fresh_part, fresh) = packed(&seen).expect("packed afresh");
        assert_eq!(
            (part, &first[..]),
            (fresh_part, &fresh[..]),
            "as packing it again"
        );
    }

    /// A file changed at the same path, or a new file put there, is packed
    /// again and never served from the packing of the one before.
    #[test]
    fn a_changed_seen_file_is_packed_again() {
        let dir = tempfile::tempdir().expect("a directory");
        let mut seen = seen_at(dir.path(), "a.assets", &data(3, 1 << 20));
        let cache = SeenPacked::default();
        let (_, first) = cache.packed(&seen).expect("packed");
        // Written again in place, the same length: its times change.
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&seen.file, data(9, 1 << 20)).expect("written over");
        seen.assets = named(&data(9, 1 << 20));
        let (part, second) = cache.packed(&seen).expect("packed again");
        assert_ne!(&first[..], &second[..], "the new bytes");
        let (fresh_part, fresh) = packed(&seen).expect("packed afresh");
        assert_eq!((part, &second[..]), (fresh_part, &fresh[..]));
        // Put there anew (another inode).
        let aside = dir.path().join("b.assets");
        std::fs::write(&aside, data(17, 1 << 19)).expect("another file");
        std::fs::rename(&aside, &seen.file).expect("put in its place");
        seen.assets = named(&data(17, 1 << 19));
        let (_, third) = cache.packed(&seen).expect("packed a third time");
        assert_eq!(&third[..], &packed(&seen).expect("afresh").1[..]);
        let (packs, kept) = cache.counts();
        assert_eq!(packs, 3);
        assert_eq!(kept, third.len() as u64, "only the file there now is kept");
    }

    /// What has not been used for its while is let go by the room keeper's
    /// turn, with no keep after it; what was used lately stays.
    #[test]
    fn packed_assets_unused_for_their_while_are_let_go_with_no_keep_after_them() {
        let dir = tempfile::tempdir().expect("a directory");
        let cache = SeenPacked::default();
        let old = seen_at(dir.path(), "old.assets", &data(1, 1 << 20));
        let new = seen_at(dir.path(), "new.assets", &data(2, 1 << 20));
        let both = cache.packed(&old).expect("packed").1.len() as u64
            + cache.packed(&new).expect("packed").1.len() as u64;
        let later = std::time::Instant::now() + PACKED_IDLE / 2;
        cache.let_go_idle_at(later);
        assert_eq!(cache.counts().1, both, "both kept within their while");
        cache.packed(&new).expect("used again");
        cache.let_go_idle_at(
            std::time::Instant::now() + PACKED_IDLE - std::time::Duration::from_secs(1),
        );
        assert_eq!(cache.counts().1, both, "still within it");
        cache.let_go_idle_at(
            std::time::Instant::now() + PACKED_IDLE + std::time::Duration::from_secs(1),
        );
        assert_eq!(cache.counts().1, 0, "both let go once their while is over");
        assert_eq!(cache.counts().0, 2, "nothing packed again meanwhile");
    }

    /// The bound is the smaller of PACKED_MOST and a sixty-fourth of the
    /// host's memory.
    #[test]
    fn what_may_be_kept_is_at_most_a_sixty_fourth_of_the_host_s_memory() {
        let most = packed_most();
        assert!(most <= PACKED_MOST);
        let meminfo = std::fs::read_to_string("/proc/meminfo").expect("meminfo");
        let total: u64 = meminfo
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))
            .and_then(|rest| rest.trim().strip_suffix("kB"))
            .and_then(|kib| kib.trim().parse::<u64>().ok())
            .expect("MemTotal")
            * 1024;
        assert_eq!(most, (total / 64).min(PACKED_MOST));
        assert_eq!(SeenPacked::default().most(), most);
    }

    /// No more than the bound is kept, the least lately used let go first;
    /// a packing larger than the bound is used and not kept.
    #[test]
    fn what_is_kept_of_packed_files_stays_within_its_bound() {
        let dir = tempfile::tempdir().expect("a directory");
        let cache = SeenPacked {
            most: 3 << 20,
            ..SeenPacked::default()
        };
        let files: Vec<SeenFile> = (0..4u8)
            .map(|index| {
                seen_at(
                    dir.path(),
                    &format!("{index}.assets"),
                    &data(index, 1 << 20),
                )
            })
            .collect();
        for seen in &files {
            cache.packed(seen).expect("packed");
            assert!(cache.counts().1 <= 3 << 20, "within the bound");
        }
        // The first, least lately used, was let go; the last three are kept.
        cache.packed(&files[3]).expect("kept");
        assert_eq!(cache.counts().0, 4, "the last is reused");
        cache.packed(&files[0]).expect("packed again");
        assert_eq!(cache.counts().0, 5, "the first was let go");
        let large = seen_at(dir.path(), "large.assets", &data(5, 4 << 20));
        cache.packed(&large).expect("packed");
        cache.packed(&large).expect("packed again");
        assert_eq!(cache.counts().0, 7, "larger than the bound: not kept");
    }

    /// Many unpackings of one assets file at once, as a pin and a start of
    /// the same point may run: each ends well, and the file is whole.
    #[test]
    fn unpackings_of_one_file_at_once_each_end_with_it_whole() {
        let dir = tempfile::tempdir().expect("a directory");
        let source = data(7, 8 << 20);
        let seen = seen_at(dir.path(), "source.assets", &source);
        let (_, bytes) = packed(&seen).expect("packed");
        let into = dir.path().join("seen");
        let name = seen.assets.clone();
        let file = into.join(format!("{name}.assets"));
        for _ in 0..20 {
            let _ = std::fs::remove_file(&file);
            let start = std::sync::Barrier::new(8);
            std::thread::scope(|scope| {
                let unpacks: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            unpacked(&bytes, &name, &into, &file)
                        })
                    })
                    .collect();
                for unpack in unpacks {
                    unpack
                        .join()
                        .expect("joined")
                        .expect("each unpacking ends well");
                }
            });
            assert!(std::fs::read(&file).expect("the file") == source, "whole");
        }
    }

    /// Many writes of one file whole at once: each ends well, and the file
    /// is one of them whole.
    #[test]
    fn writes_of_one_file_whole_at_once_each_end_with_it_whole() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("kept").join("state");
        let bytes = data(9, 8 << 20);
        for _ in 0..20 {
            let start = std::sync::Barrier::new(8);
            std::thread::scope(|scope| {
                let writes: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            write_whole(&file, &bytes)
                        })
                    })
                    .collect();
                for write in writes {
                    write.join().expect("joined").expect("each write ends well");
                }
            });
            assert!(std::fs::read(&file).expect("the file") == bytes, "whole");
        }
    }

    /// Packed assets whose table names an extent past the end of numbers
    /// (where it begins, or how long it is): unpacking says they are
    /// damaged, and makes no file.
    #[test]
    fn a_table_reaching_past_the_end_of_numbers_is_damaged_and_makes_nothing() {
        let dir = tempfile::tempdir().expect("a directory");
        for (at, length) in [(u64::MAX - 100, BLOCK as u64), (0, u64::MAX - 100)] {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(PACKED);
            bytes.extend_from_slice(&(BLOCK as u64).to_le_bytes());
            bytes.extend_from_slice(&1u64.to_le_bytes());
            bytes.extend_from_slice(&at.to_le_bytes());
            bytes.extend_from_slice(&length.to_le_bytes());
            bytes.resize(BLOCK * 2, 1);
            let file = dir
                .path()
                .join("seen")
                .join(format!("{at}-{length}.assets"));
            assert!(
                unpacked(&bytes, ASSETS, &dir.path().join("seen"), &file).is_err(),
                "damaged"
            );
            assert!(!file.exists(), "nothing is made");
        }
    }

    /// Assets beside a state that would reach past the end of a stream have
    /// no span: nothing is allocated or read for them.
    #[test]
    fn assets_reaching_past_the_end_of_a_stream_have_no_span() {
        let part = |len| AssetsPart {
            name: [b'0'; 64],
            len,
            crc: 0,
        };
        let header = |part| StateHeader {
            tag: 0,
            len: 5,
            crc: 0,
            assets: Some(part),
        };
        let fits = part(3 * BLOCK_U64);
        assert_eq!(
            assets_span(&header(fits), &fits),
            Some((2 * BLOCK_U64, 5 * BLOCK_U64, 3 * BLOCK))
        );
        let past = part(u64::MAX - BLOCK_U64);
        assert_eq!(assets_span(&header(past), &past), None);
    }

    /// A seen file whose hash is not its name is packed as it is, under
    /// that name, with no hash of it taken at the keep; the packing is never
    /// made into a file as that name, and makes nothing: it is checked where
    /// it is read to be used.
    #[test]
    fn assets_whose_hash_is_not_their_name_are_packed_and_never_unpacked_as_that_name() {
        let dir = tempfile::tempdir().expect("a directory");
        let mut seen = seen_at(dir.path(), "a.assets", &data(3, 1 << 20));
        let (_, right) = packed(&seen).expect("named by what it holds: packed");
        seen.assets = named(&data(4, 1 << 20));
        let (part, bytes) = packed(&seen).expect("packed as it is, with no hash at the keep");
        assert_eq!(
            &part.name,
            seen.assets.as_bytes(),
            "under the name it was given"
        );
        assert_eq!(bytes, right, "the same packing");
        let into = dir.path().join("seen");
        let file = into.join(format!("{}.assets", seen.assets));
        let refused = unpacked(&bytes, &seen.assets, &into, &file).expect_err("refused");
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            refused
                .to_string()
                .contains("do not hold what their name says"),
            "it says why: {refused}"
        );
        assert!(!file.exists(), "no file is made as that name");
        assert_eq!(
            std::fs::read_dir(&into).map_or(0, Iterator::count),
            0,
            "nothing beside it"
        );
    }

    /// A packing whose bytes are whole (a checksum would match them) but
    /// do not hold what the name it is unpacked as says: unpacking refuses
    /// it as invalid data and makes nothing, no file and nothing beside.
    #[test]
    fn a_packing_that_does_not_hold_what_its_name_says_is_unpacked_into_nothing() {
        let dir = tempfile::tempdir().expect("a directory");
        let whole = data(3, 1 << 20);
        let mut torn = whole.clone();
        torn[5 << 12..9 << 12].fill(0);
        let seen = seen_at(dir.path(), "torn.assets", &torn);
        let (_, bytes) = packed(&seen).expect("the torn file packed under its own name");
        let into = dir.path().join("seen");
        let name = named(&whole);
        let file = into.join(format!("{name}.assets"));
        let refused = unpacked(&bytes, &name, &into, &file).expect_err("refused");
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
        assert!(!file.exists(), "no file");
        assert_eq!(
            std::fs::read_dir(&into).expect("the directory").count(),
            0,
            "nothing beside it"
        );
        unpacked(&bytes, &seen.assets, &into, &into.join("torn.assets"))
            .expect("as its own name, it is unpacked");
    }

    /// A table said to be longer than the packed bytes that hold it is
    /// damaged, before any number past them is taken.
    #[test]
    fn a_table_longer_than_its_bytes_is_damaged_and_makes_nothing() {
        let dir = tempfile::tempdir().expect("a directory");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(PACKED);
        bytes.extend_from_slice(&(BLOCK as u64).to_le_bytes());
        bytes.extend_from_slice(&(((usize::MAX - 20) / EXTENT) as u64).to_le_bytes());
        bytes.resize(BLOCK, 0);
        let into = dir.path().join("seen");
        let file = into.join(format!("{ASSETS}.assets"));
        let refused = unpacked(&bytes, ASSETS, &into, &file).expect_err("damaged");
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
        assert!(!file.exists(), "nothing is made");
    }

    /// The door of a name is let go once no one holds or waits for it: the
    /// doors kept are only those in use.
    #[test]
    fn a_door_is_let_go_once_no_one_holds_it() {
        let here = SeenHere::default();
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for index in 0..4 {
                let (here, start) = (&here, &start);
                scope.spawn(move || {
                    start.wait();
                    here.with_door(if index % 2 == 0 { "a" } else { "b" }, || {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    });
                });
            }
        });
        assert_eq!(here.doors(), 0, "no door kept");
    }
}
