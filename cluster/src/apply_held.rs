//! For the tests of a node that falls behind the cluster: a node whose keep
//! lies under a held directory applies no entry from a given index on until
//! the hold lets it through or is let go. Its view stays where it was, as a
//! node's whose entries come late.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use tokio::sync::watch;

/// Each hold: the directory, and the first index it still holds.
static HELD: Mutex<Vec<(PathBuf, watch::Sender<u64>)>> = Mutex::new(Vec::new());

/// A hold of the node kept under a directory, from an index on: it is let
/// go when dropped.
pub struct Held {
    keep: PathBuf,
    from: watch::Sender<u64>,
}

/// Holds the node whose keep lies under `keep` before it applies the entry
/// at `from`, or any after it.
pub fn hold(keep: &Path, from: u64) -> Held {
    let from = watch::Sender::new(from);
    HELD.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((keep.to_owned(), from.clone()));
    Held {
        keep: keep.to_owned(),
        from,
    }
}

impl Held {
    /// Lets the node apply every entry before `to`, and holds it before
    /// `to`.
    pub fn let_through(&self, to: u64) {
        self.from.send_replace(to);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.from.send_replace(u64::MAX);
        HELD.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(keep, _)| *keep != self.keep);
    }
}

/// Waits while the node keeping its state at `store` is held before the
/// entry at `at`.
pub(crate) async fn until_let_go(store: &Path, at: u64) {
    let from = HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(keep, _)| store.starts_with(keep))
        .map(|(_, from)| from.subscribe());
    if let Some(mut from) = from {
        let _ = from.wait_for(|from| at < *from).await;
    }
}
