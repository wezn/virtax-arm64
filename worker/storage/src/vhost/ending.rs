//! For tests: kills the storage server's process, as an end it is not told
//! of, the nth time a request reaches a point between its steps.

use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};

/// A point between a request's steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Point {
    /// The disk has done what was asked; the answer is not in the used ring.
    Written = 1,
    /// The answer is in the used ring; the region's mark is not cleared.
    Answered = 2,
}

static AT: AtomicU8 = AtomicU8::new(0);
static LEFT: AtomicU32 = AtomicU32::new(0);

/// Kills the process the `nth` time (counted from one) a request reaches
/// `point`.
pub fn kill_at(point: Point, nth: u32) {
    LEFT.store(nth, Ordering::SeqCst);
    AT.store(point as u8, Ordering::SeqCst);
}

pub(super) fn reached(point: Point) {
    if AT.load(Ordering::SeqCst) != point as u8 {
        return;
    }
    if LEFT.fetch_sub(1, Ordering::SeqCst) == 1 {
        // SAFETY: kill sends a signal to this process and touches no memory.
        unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
    }
}
