//! Keeps the host's processors out of the idle states that take long to
//! leave while a pool volume reached through a target is open: a pool read
//! waits on the host as much as on the target, and a processor waking from
//! its deepest idle state adds a third of a millisecond to it or more.
//!
//! It asks this of the kernel by its own request for it: the bound, in
//! microseconds, written once to `/dev/cpu_dma_latency`, which holds for
//! every processor while that file stays open and is gone once it is closed
//! or the process ends. No setting of the host is changed.

use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

/// The kernel's file a process asks a bound on its processors' wake-up time
/// through.
pub const DEVICE: &str = "/dev/cpu_dma_latency";

/// The longest a processor may take to leave an idle state while a target's
/// pool volume is open, in microseconds. It keeps the light states (Intel's
/// C1 and C1E, 1 to 2 us) and leaves out the deep ones, measured on the
/// clusters' own hosts on 29 Dec 2026: Intel's C6 (290 us to leave) and AMD's
/// C2 (800 us). There a 4 KiB pool read at depth 1 on an idle host took 0.53
/// to 0.70 ms with them, and 0.11 and 0.26 ms without.
pub const BOUND_US: u32 = 10;

/// The request, held for as long as any [`Hold`] of it is.
pub struct Awake {
    device: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    holds: usize,
    open: Option<File>,
    /// The kernel could not be asked: said once, and not asked again.
    refused: bool,
}

/// One target pool volume's part of the request: the last one dropped lets
/// it go.
pub struct Hold(Arc<Awake>);

impl Awake {
    /// The request asked of the kernel's own file.
    pub fn new() -> Arc<Self> {
        Self::at(PathBuf::from(DEVICE))
    }

    /// The request asked through the file at `device`.
    pub fn at(device: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            device,
            state: Mutex::new(State::default()),
        })
    }

    /// A hold of the request: the first asks it of the kernel, the others
    /// only count. A kernel that cannot be asked is said so once, and the
    /// server goes on as before.
    pub fn hold(self: &Arc<Self>) -> Hold {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.holds += 1;
        if state.open.is_none() && !state.refused {
            match self.ask() {
                Ok(open) => {
                    tracing::info!(
                        bound_us = BOUND_US,
                        "the host's processors are kept out of idle states that take over {BOUND_US} us to leave while the pool is open"
                    );
                    state.open = Some(open);
                }
                Err(error) => {
                    state.refused = true;
                    tracing::warn!(
                        device = %self.device.display(),
                        %error,
                        "the host's kernel cannot be asked to keep its processors out of deep idle: pool reads wait on their wake-up as before"
                    );
                }
            }
        }
        Hold(Arc::clone(self))
    }

    fn ask(&self) -> std::io::Result<File> {
        let mut open = OpenOptions::new().write(true).open(&self.device)?;
        open.write_all(&BOUND_US.to_ne_bytes())?;
        Ok(open)
    }

    /// Whether the request is held of the kernel now: for a test.
    #[cfg(test)]
    pub fn held(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .open
            .is_some()
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.holds = state.holds.saturating_sub(1);
        if state.holds == 0 && state.open.take().is_some() {
            tracing::info!(
                "the host's processors may go into deep idle again: no pool reached through a target is open"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("a directory");
        let path = dir.path().join("cpu_dma_latency");
        std::fs::write(&path, b"").expect("the device's stand-in");
        (dir, path)
    }

    #[test]
    fn the_bound_is_written_at_the_first_hold_and_kept() {
        let (_dir, path) = device();
        let awake = Awake::at(path.clone());
        assert!(!awake.held(), "asked of nothing before a hold");
        let first = awake.hold();
        assert!(awake.held(), "the descriptor is kept");
        assert_eq!(std::fs::read(&path).expect("read"), BOUND_US.to_ne_bytes());
        drop(first);
    }

    #[test]
    fn a_second_hold_writes_nothing_more_and_the_last_lets_go() {
        let (_dir, path) = device();
        let awake = Awake::at(path.clone());
        let first = awake.hold();
        std::fs::write(&path, b"").expect("emptied, to see a second write");
        let second = awake.hold();
        assert_eq!(
            std::fs::read(&path).expect("read"),
            b"",
            "a second hold asks nothing more"
        );
        drop(first);
        assert!(awake.held(), "held while one hold is");
        drop(second);
        assert!(!awake.held(), "the last one lets go");
    }

    #[test]
    fn a_missing_device_is_said_once_and_nothing_fails() {
        let dir = tempfile::tempdir().expect("a directory");
        let awake = Awake::at(dir.path().join("none"));
        let first = awake.hold();
        let second = awake.hold();
        assert!(!awake.held());
        assert!(
            awake
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .refused,
            "said once, and not asked again"
        );
        drop((first, second));
    }
}
