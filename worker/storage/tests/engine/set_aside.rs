//! A part of the log that cannot be cleaned now is left for later, said
//! once, and keeps no other part of that disk's log from being cleaned.

use super::*;

/// A pool whose reads within one place fail, while it is set: what a part of
/// the log read through from a pool that does not answer for it gives.
struct ReadsRefused {
    pool: Arc<dyn PoolIo>,
    refused: Mutex<Option<(u64, u64)>>,
    tries: AtomicU64,
}

impl Through for ReadsRefused {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        let refused = *self.refused.lock().expect("refused");
        if let Some((from, to)) = refused
            && at < to
            && at + into.len() as u64 > from
        {
            self.tries.fetch_add(1, Ordering::SeqCst);
            return Err(PoolFailure(String::from("the pool does not answer there")));
        }
        self.pool.read(at, into)
    }
}

through!(ReadsRefused);

/// Segments 0 and 1 of the log mostly written over and pushed on worker-0;
/// worker-1 takes the disk over, so that the cleaner reads them from the
/// pool, which refuses every read of the one with the fewest live bytes.
/// The other is cleaned meanwhile, the refused one is left for later and
/// said once however often it is tried again, and once the pool answers it
/// is cleaned too.
#[test]
fn a_segment_that_cannot_be_cleaned_is_left_for_later_and_keeps_no_other_from_being_cleaned() {
    virtax_storage::engine::set_aside_cleaning_for(Duration::from_millis(300));
    let place = Place::small();
    let volume = VolumeName::from("v");
    let size = 64 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        engine.hold_cleaning(true);
        let disk = engine.warm(&volume).expect("warm");
        for at in 0..12 {
            model.write(&disk, at * MIB, &pattern(at + 1, MIB as usize));
        }
        // Most of what the first two segments hold written over.
        model.write(&disk, 0, &pattern(50, (7 * MIB / 2) as usize));
        model.write(&disk, 4 * MIB, &pattern(51, (7 * MIB / 2) as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        drop(disk);
        let _ = engine.stop();
    }
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let refusing = Arc::new(ReadsRefused {
        pool: place.base(),
        refused: Mutex::new(None),
        tries: AtomicU64::new(0),
    });
    let engine = place.worker_on("worker-1", Arc::clone(&refusing) as Arc<dyn PoolIo>);
    engine.hold_cleaning(true);
    let disk = engine.warm(&volume).expect("warm on worker-1");
    let layer = LayerName::from("v-0");
    let before = stats(&engine, "v-0");
    // The victims the cleaner may take, the fewest live bytes first.
    let mut victims: Vec<(u32, u64)> = before
        .live
        .iter()
        .filter(|(ordinal, bytes)| {
            u64::from(**ordinal) * 4 * MIB + 4 * MIB <= before.pushed && **bytes < 2 * MIB
        })
        .map(|(ordinal, bytes)| (*ordinal, *bytes))
        .collect();
    victims.sort_by_key(|(_, bytes)| *bytes);
    assert!(victims.len() >= 2, "two segments to clean: {before:?}");
    let (refused, other) = (victims[0].0, victims[1].0);
    let (_, _, at) = engine
        .log_places(&layer)
        .into_iter()
        .find(|(ordinal, _, _)| *ordinal == refused)
        .expect("the refused segment has a place");
    *refusing.refused.lock().expect("refused") = Some((at, at + 4 * MIB));
    engine.hold_cleaning(false);

    // Writes elsewhere give the cleaner its allowance, pass after pass.
    let mut seed = 100;
    let mut write_on = |model: &mut Model| {
        model.write(&disk, (20 + seed % 8) * MIB, &pattern(seed, MIB as usize));
        seed += 1;
    };
    let began = Instant::now();
    while !stats(&engine, "v-0").given_back.contains(&other) {
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "the other segment is cleaned meanwhile: {:?}",
            stats(&engine, "v-0")
        );
        write_on(&mut model);
        thread::sleep(Duration::from_millis(20));
    }
    let after = stats(&engine, "v-0");
    assert!(
        !after.given_back.contains(&refused),
        "the refused one is not: {after:?}"
    );
    // Tried again after its while, and said once however often.
    let tried = refusing.tries.load(Ordering::SeqCst);
    let began = Instant::now();
    while refusing.tries.load(Ordering::SeqCst) <= tried {
        assert!(
            began.elapsed() < Duration::from_secs(30),
            "the refused segment is tried again"
        );
        write_on(&mut model);
        thread::sleep(Duration::from_millis(20));
    }
    let (_, said) = engine.cleaning_set_aside(&layer);
    assert_eq!(
        said,
        1,
        "said once, tried {} times",
        refusing.tries.load(Ordering::SeqCst)
    );
    // The pool answers again: it is cleaned at last.
    *refusing.refused.lock().expect("refused") = None;
    let began = Instant::now();
    while !stats(&engine, "v-0").given_back.contains(&refused) {
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "the refused segment is cleaned once the pool answers: {:?}",
            stats(&engine, "v-0")
        );
        write_on(&mut model);
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(engine.cleaning_set_aside(&layer).1, 1, "still said once");
    model.check(&disk);
    drop(disk);
    let _ = engine.stop();
    virtax_storage::engine::set_aside_cleaning_for(Duration::ZERO);
}
