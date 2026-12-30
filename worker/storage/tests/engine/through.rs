//! One way for a test's wrapper of a pool volume to hand every call to the
//! pool under it: the wrapper implements [`Through`], overriding only the
//! calls it means to change, and is made a pool by [`through!`]; every other
//! call reaches the pool under it,
//! one added to [`PoolIo`] later too once it is added here, which
//! [`every_pool_call_is_handed_through`] holds to. A wrapper that missed one
//! (the pool's fresh mark, its shapes) would run, silently, another pool.
//! A method the pool's trait makes of another of its own (`read_into_then`
//! of `read_then`) is made so here too, so that a wrapper that changes the
//! one changes the other.

use super::*;
use virtax_storage::engine::LetGo;

pub trait Through: Send + Sync {
    /// The pool volume every call not overridden goes to.
    fn inner(&self) -> &dyn PoolIo;

    fn size(&self) -> u64 {
        self.inner().size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.inner().refresh()
    }

    fn block(&self) -> u32 {
        self.inner().block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.inner().read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.inner().write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.inner().write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.inner().flush()
    }

    fn writes_in_flight(&self) -> u64 {
        self.inner().writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.inner().reads_given_back_empty()
    }

    fn bucket_counts(&self) -> Option<virtax_storage::bucket::BucketCounts> {
        self.inner().bucket_counts()
    }

    fn forget(&self, at: u64, len: u64) {
        self.inner().forget(at, len);
    }

    fn fresh(&self, at: u64, len: u64) {
        self.inner().fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.inner().unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.inner().shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<Duration> {
        self.inner().checkpoints_apart()
    }

    fn give_back(&self, at: u64, len: u64) -> Result<LetGo, PoolFailure> {
        self.inner().give_back(at, len)
    }

    fn life(&self, at: u64) -> u64 {
        self.inner().life(at)
    }

    fn new_life(&self, at: u64, len: u64) {
        self.inner().new_life(at, len);
    }

    fn give_back_in(&self, at: u64, len: u64, life: u64) -> Result<Option<LetGo>, PoolFailure> {
        self.inner().give_back_in(at, len, life)
    }

    fn deletes_given_back(&self) -> bool {
        self.inner().deletes_given_back()
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.inner().held_by(holds);
    }

    fn let_go_unwritten(&self, at: u64, len: u64) {
        self.inner().let_go_unwritten(at, len);
    }

    fn written(&self, at: u64, len: u64) {
        self.inner().written(at, len);
    }

    fn patience(&self) -> Option<std::time::Duration> {
        self.inner().patience()
    }

    fn delete(&self, at: u64, len: u64, freed: Option<&str>) -> Result<bool, PoolFailure> {
        self.inner().delete(at, len, freed)
    }

    fn owned_by(&self, at: u64, len: u64, owner: &str) {
        self.inner().owned_by(at, len, owner);
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.inner().read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.inner().write_then(at, data, done);
    }

    /// As the pool's trait has it: by this wrapper's own `read_then`, so
    /// that a wrapper that changes reads changes these too.
    fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
        Through::read_then(self, at, into.len(), done);
    }

    /// As the pool's trait has it: by this wrapper's own `write_then`.
    fn write_bytes_then(&self, at: u64, data: bytes::Bytes, done: WriteDone) {
        Through::write_then(self, at, Arc::from(&data[..]), done);
    }
}

/// Implements [`PoolIo`] for each given type by its [`Through`]: every
/// method of the pool's trait handed to the type's own.
macro_rules! through {
    ($($wrapper:ty),+ $(,)?) => {$(
        impl virtax_storage::engine::PoolIo for $wrapper {
            fn size(&self) -> u64 {
                crate::through::Through::size(self)
            }

            fn refresh(&self) -> Result<u64, virtax_storage::engine::PoolFailure> {
                crate::through::Through::refresh(self)
            }

            fn block(&self) -> u32 {
                crate::through::Through::block(self)
            }

            fn read(&self, at: u64, into: &mut [u8]) -> Result<(), virtax_storage::engine::PoolFailure> {
                crate::through::Through::read(self, at, into)
            }

            fn write(&self, at: u64, data: &[u8]) -> Result<(), virtax_storage::engine::PoolFailure> {
                crate::through::Through::write(self, at, data)
            }

            fn write_zeroes(&self, at: u64, len: u64) -> Result<(), virtax_storage::engine::PoolFailure> {
                crate::through::Through::write_zeroes(self, at, len)
            }

            fn flush(&self) -> Result<(), virtax_storage::engine::PoolFailure> {
                crate::through::Through::flush(self)
            }

            fn writes_in_flight(&self) -> u64 {
                crate::through::Through::writes_in_flight(self)
            }

            fn reads_given_back_empty(&self) -> bool {
                crate::through::Through::reads_given_back_empty(self)
            }

            fn bucket_counts(&self) -> Option<virtax_storage::bucket::BucketCounts> {
                crate::through::Through::bucket_counts(self)
            }

            fn forget(&self, at: u64, len: u64) {
                crate::through::Through::forget(self, at, len);
            }

            fn fresh(&self, at: u64, len: u64) {
                crate::through::Through::fresh(self, at, len);
            }

            fn unwritten(&self, at: u64, len: u64) {
                crate::through::Through::unwritten(self, at, len);
            }

            fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
                crate::through::Through::shaped(self, at, len, shape);
            }

            fn checkpoints_apart(&self) -> Option<std::time::Duration> {
                crate::through::Through::checkpoints_apart(self)
            }

            fn give_back(&self, at: u64, len: u64) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
                crate::through::Through::give_back(self, at, len)
            }

            fn life(&self, at: u64) -> u64 {
                crate::through::Through::life(self, at)
            }

            fn new_life(&self, at: u64, len: u64) {
                crate::through::Through::new_life(self, at, len);
            }

            fn give_back_in(&self, at: u64, len: u64, life: u64) -> Result<Option<virtax_storage::engine::LetGo>, virtax_storage::engine::PoolFailure> {
                crate::through::Through::give_back_in(self, at, len, life)
            }

            fn deletes_given_back(&self) -> bool {
                crate::through::Through::deletes_given_back(self)
            }

            fn held_by(&self, holds: virtax_storage::bucket::Holds) {
                crate::through::Through::held_by(self, holds);
            }

            fn let_go_unwritten(&self, at: u64, len: u64) {
                crate::through::Through::let_go_unwritten(self, at, len);
            }

            fn written(&self, at: u64, len: u64) {
                crate::through::Through::written(self, at, len);
            }

            fn patience(&self) -> Option<std::time::Duration> {
                crate::through::Through::patience(self)
            }

            fn delete(&self, at: u64, len: u64, freed: Option<&str>) -> Result<bool, virtax_storage::engine::PoolFailure> {
                crate::through::Through::delete(self, at, len, freed)
            }

            fn owned_by(&self, at: u64, len: u64, owner: &str) {
                crate::through::Through::owned_by(self, at, len, owner);
            }

            fn read_then(&self, at: u64, len: usize, done: virtax_storage::engine::ReadDone) {
                crate::through::Through::read_then(self, at, len, done);
            }

            fn write_then(&self, at: u64, data: std::sync::Arc<[u8]>, done: virtax_storage::engine::WriteDone) {
                crate::through::Through::write_then(self, at, data, done);
            }

            fn read_into_then(&self, at: u64, into: Vec<u8>, done: virtax_storage::engine::ReadDone) {
                crate::through::Through::read_into_then(self, at, into, done);
            }

            fn write_bytes_then(&self, at: u64, data: bytes::Bytes, done: virtax_storage::engine::WriteDone) {
                crate::through::Through::write_bytes_then(self, at, data, done);
            }
        }
    )+};
}

/// The names of the methods of the trait or impl that `head` opens in
/// `text`, to its closing brace at the line's start.
fn methods(text: &str, head: &str) -> BTreeSet<String> {
    let from = text.find(head).expect("the block");
    let block = &text[from..];
    let end = block.find("\n}\n").expect("the block's end");
    block[..end]
        .lines()
        .filter_map(|line| {
            let line = line.trim_start();
            let name = line.strip_prefix("fn ")?;
            Some(name.split(['(', '<']).next()?.to_owned())
        })
        .collect()
}

/// Every method of [`PoolIo`] is in [`Through`] and handed through by
/// [`through!`]: a method added to the pool's trait and
/// not here fails this, not a test that then runs another pool than it says.
#[test]
fn every_pool_call_is_handed_through() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let trait_text =
        std::fs::read_to_string(root.join("src/engine/pool.rs")).expect("the pool's trait");
    let here = std::fs::read_to_string(root.join("tests/engine/through.rs")).expect("this file");
    let calls = methods(&trait_text, "pub trait PoolIo");
    assert!(calls.len() > 20, "the trait's methods were read: {calls:?}");
    let through = methods(&here, "pub trait Through");
    let handed = methods(&here, "macro_rules! through");
    let missing: Vec<&String> = calls
        .iter()
        .filter(|call| !through.contains(*call) || !handed.contains(*call))
        .collect();
    assert!(missing.is_empty(), "not handed through: {missing:?}");
}
