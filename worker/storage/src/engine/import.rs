use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use super::cluster::LayerName;
use super::engine::Engine;
use super::format::BLOCK;
use super::layer::{Phase, Write, push};
use super::{EngineError, SECTOR};

pub struct Imported {
    pub layer: LayerName,
    pub size: u64,
    pub data: u64,
}

const STEP: usize = 4 << 20;

/// Where the next data of `file` lies from `from` on: `size` when the
/// file says none is left (ENXIO). Any other failure of the look is the
/// failure it is, never taken for the file's end.
fn next_data(file: &File, from: u64, size: u64) -> std::io::Result<u64> {
    let Ok(offset) = libc::off_t::try_from(from) else {
        return Ok(from);
    };
    match looked(file, offset) {
        Ok(found) => Ok(found),
        Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
            Ok(if from < size { size } else { from })
        }
        Err(error) => Err(error),
    }
}

fn looked(file: &File, offset: libc::off_t) -> std::io::Result<u64> {
    #[cfg(feature = "testing")]
    if let Some(errno) = LOOK_FAILS.with(|fails| {
        fails
            .get()
            .filter(|(from, _)| i64::try_from(*from).is_ok_and(|from| offset >= from))
            .map(|(_, errno)| errno)
    }) {
        return Err(std::io::Error::from_raw_os_error(errno));
    }
    // SAFETY: lseek on a descriptor this function borrows; it reads no memory.
    let found = unsafe { libc::lseek(file.as_raw_fd(), offset, libc::SEEK_DATA) };
    u64::try_from(found).map_err(|_| std::io::Error::last_os_error())
}

#[cfg(feature = "testing")]
thread_local! {
    static LOOK_FAILS: std::cell::Cell<Option<(u64, i32)>> = const { std::cell::Cell::new(None) };
}

/// For a test: every look for data at `from` or past it, on this thread,
/// fails with `errno`, as a failing device answers; None ends it.
#[cfg(feature = "testing")]
pub fn look_for_data_fails(from: Option<(u64, i32)>) {
    LOOK_FAILS.with(|fails| fails.set(from));
}

impl Engine {
    pub fn import(&self, layer: &LayerName, path: &Path) -> Result<Imported, EngineError> {
        let started = Instant::now();
        let file = File::open(path).map_err(|source| EngineError::Io {
            what: format!("opening {}", path.display()),
            source,
        })?;
        let size = file
            .metadata()
            .map_err(|source| EngineError::Io {
                what: format!("reading {}", path.display()),
                source,
            })?
            .len();
        if !size.is_multiple_of(SECTOR) {
            return Err(EngineError::Invalid(format!(
                "{} is {size} bytes, not whole sectors of 512",
                path.display()
            )));
        }
        // Written by this engine from here: a refused put of its places is
        // asked of the record as this engine's own until the import ends.
        let _importing = Importing::begin(&self.importing, layer);
        let fresh = self.fresh_layer(layer)?;
        let mut buffer = vec![0; STEP];
        let mut at = 0u64;
        let mut data = 0u64;
        while at < size {
            let found = next_data(&file, at, size).map_err(|source| EngineError::Io {
                what: format!("looking for data in {} at {at}", path.display()),
                source,
            })?;
            at = found.max(at) / BLOCK as u64 * BLOCK as u64;
            if at >= size {
                break;
            }
            let len = (size - at).min(STEP as u64) as usize;
            file.read_exact_at(&mut buffer[..len], at)
                .map_err(|source| EngineError::Io {
                    what: format!("reading {}", path.display()),
                    source,
                })?;
            let mut writes = Vec::new();
            let mut run: Option<usize> = None;
            for (index, block) in buffer[..len].chunks(BLOCK).enumerate() {
                let zero = block.iter().all(|byte| *byte == 0);
                match (run, zero) {
                    (None, false) => run = Some(index * BLOCK),
                    (Some(start), true) => {
                        writes.push((start, index * BLOCK));
                        run = None;
                    }
                    _ => {}
                }
            }
            if let Some(start) = run {
                writes.push((start, len));
            }
            let batch: Vec<Write<'_>> = writes
                .iter()
                .map(|&(start, end)| Write::Data {
                    sector: (at + start as u64) / SECTOR,
                    data: &buffer[start..end],
                })
                .collect();
            data += writes
                .iter()
                .map(|(start, end)| (end - start) as u64)
                .sum::<u64>();
            if !batch.is_empty() {
                fresh
                    .append(&batch)
                    .map_err(|error| EngineError::Invalid(error.to_string()))?;
            }
            at += len as u64;
        }
        let end = fresh.seal();
        // Recorded as a freeze records it: a copy of this build, so that a
        // copy never recorded safe is read from the pool whole.
        let attempt = super::layer::freeze_begun(&fresh);
        if let Err(error) = super::layer::frozen_at(&fresh, end, attempt) {
            tracing::warn!(%layer, %error, "where an imported layer ends was not recorded on this worker's disk");
        }
        fresh.sealed();
        fresh.push_began();
        push(&self.shared, &fresh);
        if fresh.phase() != Phase::Whole {
            return Err(fresh
                .failure()
                .map_or(EngineError::Stopped, EngineError::Invalid));
        }
        tracing::info!(%layer, size, data, took = ?started.elapsed(), "a file was imported as a frozen layer");
        self.keep(&fresh);
        Ok(Imported {
            layer: Arc::clone(&fresh).name.clone(),
            size,
            data,
        })
    }
}

/// A layer marked as imported here while it is.
struct Importing<'a> {
    importing: &'a std::sync::Mutex<std::collections::BTreeSet<LayerName>>,
    layer: LayerName,
}

impl<'a> Importing<'a> {
    fn begin(
        importing: &'a std::sync::Mutex<std::collections::BTreeSet<LayerName>>,
        layer: &LayerName,
    ) -> Self {
        importing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(layer.clone());
        Self {
            importing,
            layer: layer.clone(),
        }
    }
}

impl Drop for Importing<'_> {
    fn drop(&mut self) {
        self.importing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.layer);
    }
}
