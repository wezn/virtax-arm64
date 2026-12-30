//! A save of memory whose write the pool refuses once is tried again, and
//! the try goes on in the places the try before it took: it never takes a
//! second set of them, and so ends where the pool has room for one.

use super::*;
use through::Through;

/// A pool volume that refuses its `at`-th write of a layer's data (a write
/// of at least 1 MiB), once.
struct RefusesOnce {
    pool: Arc<dyn PoolIo>,
    at: u64,
    writes: AtomicU64,
    refused: AtomicBool,
}

impl RefusesOnce {
    fn refuses(&self, len: usize) -> bool {
        len >= 1 << 20
            && self.writes.fetch_add(1, Ordering::SeqCst) + 1 == self.at
            && !self.refused.swap(true, Ordering::SeqCst)
    }
}

impl Through for RefusesOnce {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if self.refuses(data.len()) {
            return Err(PoolFailure(String::from("the pool refuses one write")));
        }
        self.pool.write(at, data)
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if self.refuses(data.len()) {
            return done(Err(PoolFailure(String::from("the pool refuses one write"))));
        }
        self.pool.write_then(at, data, done);
    }
    fn write_bytes_then(&self, at: u64, data: bytes::Bytes, done: WriteDone) {
        if self.refuses(data.len()) {
            return done(Err(PoolFailure(String::from("the pool refuses one write"))));
        }
        self.pool.write_bytes_then(at, data, done);
    }
}

through!(RefusesOnce);

/// A pool of 16 places of 4 MiB, and a layer of 40 MiB that takes 11 of them
/// (with its index): one write of its save is refused, the save is tried
/// again, and it ends in those 11, the layer coming back whole.
#[test]
fn a_save_tried_again_after_a_refused_write_goes_on_in_the_places_it_took() {
    let place = Place::new(64 * MIB, 4 * MIB, 2 * MIB);
    let size = 40 * MIB;
    let memory = pattern(91, size as usize);
    let pool = Arc::new(RefusesOnce {
        pool: place.base(),
        at: 2,
        writes: AtomicU64::new(0),
        refused: AtomicBool::new(false),
    });
    let saver = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let layer = MemoryLayerName::try_from("saved-again").expect("a name");
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    saver
        .save_memory(&layer, &source)
        .expect("saved, though one write was refused, in the places it took");
    assert!(pool.refused.load(Ordering::SeqCst), "a write was refused");
    let bringer = place.worker("worker-1");
    let sink = Sink {
        memory: Mutex::new(vec![0; size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    bringer.bring_memory(&layer, &sink).expect("brought back");
    assert!(*sink.memory.lock().expect("sink") == memory, "whole");
}
