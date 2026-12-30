use super::*;

use virtax_storage::engine::SegmentKind;

const SEGMENT: u64 = 4 * MIB;
const KEPT: usize = 8;
const DISK: u64 = 8 * MIB;
/// What the worker keeps for what is new once room from outside came: a
/// reserve a loan comes from, as long as the longest tail a loan is lent
/// for (three segments with no place, here) and one more: a loan is lent
/// all or nothing.
const RESERVE_ONCE_ROOM_CAME: usize = 4;
/// How long a test here may take before its watch says the layer's state
/// and last decisions about room, and the test binary exits: no wait of a
/// test that stops can hang the suite.
const WATCHED: Duration = Duration::from_secs(300);

/// A pool of `segments` whose worker keeps KEPT for what is new.
fn short_place(segments: u64) -> Place {
    let place = Place::new(segments * SEGMENT, SEGMENT, 2 * MIB);
    place.record.state.lock().expect("record").kept = KEPT;
    // With VIRTAX_TEST_FILE_MS, each command of the file pool takes that
    // long, as a pool a write takes time to reach.
    if let Some(ms) = std::env::var("VIRTAX_TEST_FILE_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
    {
        place.pool.set_delay(Duration::from_millis(ms));
    }
    place
}

fn free(place: &Place) -> usize {
    place.record.state.lock().expect("record").free()
}

/// Whether the record has the worker's reserve whole again within 10 s: a
/// give-back repays its loan and then tells the record, so a test that sees
/// the loan repaid may look before the place is free in the record.
fn reserve_whole(place: &Place) -> bool {
    let since = Instant::now();
    loop {
        if free(place) >= KEPT {
            return true;
        }
        if since.elapsed() > Duration::from_secs(10) {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until layer v-0 has placed both checkpoint slots and pushed all it
/// wrote: what a test that counts places exactly assumes before it fills the
/// pool. A slot still lacking a place when the pool goes short is lent one
/// on the layer's returns, out of the reserve, and the count is one off.
fn both_slots_placed_and_all_pushed(source: &Arc<Engine>) {
    let mut moving = Moving::traced(source, "v-0");
    loop {
        let now = stats(source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("both checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
}

/// Another layer takes every free segment but `leave`: room that never
/// comes back from outside.
fn fill_to(place: &Place, leave: usize) {
    let mut state = place.record.state.lock().expect("record");
    let mut free = state.free();
    for segment in &mut state.segments {
        if free <= leave {
            break;
        }
        if segment.usage == Use::Free {
            segment.usage = Use::Held {
                by: NodeName::from("worker-9"),
                layer: AnyLayer::Disk(LayerName::from("other-0")),
            };
            free -= 1;
        }
    }
}

/// Whether a layer at a pool that turned short in one step keeps no room
/// it could give back, or waits, saying so, as one whose tail lacks more
/// segments than it would give back: lent nothing, which the pool allows.
fn settled_or_said(now: &virtax_storage::engine::LogStats) -> bool {
    let settled = now.owed == 0 && now.unreached == 0 && now.pinned.is_empty();
    let said = now.unlent.is_some_and(|(needed, returns)| needed > returns);
    settled || said
}

/// Another layer gives back `count` of the segments it took: room that
/// comes from outside.
fn hand_back(place: &Place, count: usize) {
    let other = AnyLayer::Disk(LayerName::from("other-0"));
    let mut state = place.record.state.lock().expect("record");
    for segment in state
        .segments
        .iter_mut()
        .filter(|segment| segment.layer() == Some(&other))
        .take(count)
    {
        segment.usage = Use::Free;
    }
}

/// The stats of `layer` once it owes nothing: the checkpoint that repays a
/// loan follows the push within an idle round of it.
fn repaid(engine: &Engine, layer: &str) -> virtax_storage::engine::LogStats {
    let since = Instant::now();
    loop {
        let now = stats(engine, layer);
        if (now.owed == 0 && now.pushed >= now.end) || since.elapsed() > Duration::from_secs(10) {
            return now;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Whether a layer goes on: what it writes, pushes, gives back or borrows
/// changes at least once a minute. A test that waits on it waits on its
/// outcome, as long as a loaded host takes, and fails only on a layer
/// that has stopped.
struct Moving {
    seen: Option<(u64, u64, usize, u64, u64)>,
    since: Instant,
    /// The layer's last decisions about room, said when it stops.
    traced: Option<Box<dyn Fn() -> Vec<String>>>,
}

impl Moving {
    fn new() -> Self {
        Self {
            seen: None,
            since: Instant::now(),
            traced: None,
        }
    }

    /// As [`Moving::new`], saying `layer`'s last decisions about room when
    /// it stops.
    fn traced(engine: &Arc<Engine>, layer: &str) -> Self {
        let (engine, layer) = (Arc::clone(engine), LayerName::from(layer));
        Self {
            traced: Some(Box::new(move || engine.traced(&layer))),
            ..Self::new()
        }
    }

    fn goes_on(&mut self, what: &str, now: &virtax_storage::engine::LogStats) {
        let seen = (
            now.end,
            now.pushed,
            now.given_back.len(),
            now.borrowed,
            now.checkpoint,
        );
        if self.seen != Some(seen) {
            self.seen = Some(seen);
            self.since = Instant::now();
        }
        if self.since.elapsed() >= Duration::from_secs(60) {
            let traced = self
                .traced
                .as_ref()
                .map(|traced| traced())
                .unwrap_or_default();
            panic!(
                "{what}: the layer has not moved for a minute: {now:?}\nits last decisions about room:\n{}",
                traced.join("\n")
            );
        }
    }
}

/// Runs `work` on a thread of its own: its answer, or, when it does not end
/// within a minute, a failure naming `what` with the state and the last
/// decisions about room of each of `layers` on `engine`.
fn within_a_minute<T: Send + 'static>(
    place: &Place,
    what: &str,
    engine: &Engine,
    layers: &[&str],
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (sender, receiver) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = sender.send(work());
    });
    receiver
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| {
            // A write that does not end says where it stands: the pool's
            // free segments and the reserve, and each layer's places held in
            // the record, state (its last loan refused: `unlent`, as
            // needed and returns) and last decisions about room.
            let (free, kept) = {
                let state = place.record.state.lock().expect("record");
                (state.free(), state.kept)
            };
            let said: Vec<String> = layers
                .iter()
                .map(|layer| {
                    format!(
                        "{layer}: {} places held\n{:?}\nits last decisions about room:\n{}",
                        held_places(place, layer),
                        stats(engine, layer),
                        engine.traced(&LayerName::from(*layer)).join("\n")
                    )
                })
                .collect();
            panic!(
                "{what} did not end within a minute: the pool has {free} free segments, {kept} kept\n{}",
                said.join("\n")
            )
        })
}

/// How many places the record holds for `layer`: its log's and its
/// checkpoints'.
fn held_places(place: &Place, layer: &str) -> usize {
    let layer = AnyLayer::Disk(LayerName::from(layer));
    place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(&layer))
        .count()
}

/// Writes a MiB at each `(at, seed)` of `writes`, each flushed, on a thread
/// of its own: the model, or a failure naming `what`, with the layer's state
/// and last decisions about room, when they do not end within a minute. A
/// test writes so while it holds the push or the look: a write that waits on
/// what it holds fails, and never hangs the test.
fn mib_writes_within_a_minute(
    what: &str,
    engine: &Arc<Engine>,
    disk: &Arc<Disk>,
    mut model: Model,
    writes: Vec<(u64, u64)>,
) -> Model {
    let (sender, receiver) = std::sync::mpsc::channel();
    let disk = Arc::clone(disk);
    thread::spawn(move || {
        for (at, seed) in writes {
            model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
            disk.flush().expect("a flush");
        }
        let _ = sender.send(model);
    });
    receiver
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| {
            panic!(
                "{what} did not end within a minute: {:?}\nits last decisions about room:\n{}",
                stats(engine, "v-0"),
                engine.traced(&LayerName::from("v-0")).join("\n")
            )
        })
}

/// The guest's overwrites of a live layer at the reserve, with no room from
/// outside: `cleaned`, small writes besides that leave segments partly
/// read, which the cleaner copies (040's shape); else the guest's overwrites
/// alone, which leave whole segments it wrote over (041's). `paced`, the push settles after each round; else the
/// guest writes on. Whatever the guest has written is pushed, what the layer
/// borrowed is given back and the reserve is whole again, by the layer
/// alone; the guest's writes go on, or wait and say so (they may wait for
/// room that only what is written over can free). Room from outside lets
/// them end.
fn at_the_reserve(cleaned: bool, paced: bool) {
    at_the_reserve_slowed(cleaned, paced, Duration::ZERO, Outside::Comes);
}

/// Whether room comes from outside once the guest waits settled.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outside {
    Comes,
    Never,
}

/// As [`at_the_reserve`], on a pool each command of which takes `slowed`:
/// one a write takes time to reach, whose push lags the log. With
/// `Outside::Never`, no room comes from outside until the layer has ended
/// its writes by what it frees itself, or waits, saying so, its log's end
/// still: as the push lags, it can come to need more than it can free
/// (three segments with no place against two returns, and no copy that
/// pays for the write's spill), and then waiting is right.
fn at_the_reserve_slowed(cleaned: bool, paced: bool, slowed: Duration, outside: Outside) {
    let place = short_place(16);
    if !slowed.is_zero() {
        place.set_delay(slowed);
    }
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    scribble(&mut model, &disk, 6, 50);
    disk.flush().expect("a flush");
    settle(&source);
    let rounds = Arc::new(AtomicU64::new(0));
    let writing = {
        let (source, disk, rounds) = (Arc::clone(&source), Arc::clone(&disk), Arc::clone(&rounds));
        thread::spawn(move || {
            for round in 0..40u64 {
                rounds.store(round, Ordering::SeqCst);
                overwrite(&mut model, &disk, 1, 2 * MIB);
                if cleaned {
                    model.write(
                        &disk,
                        (round % 6) * MIB,
                        &pattern(round + 50, (256 << 10) as usize),
                    );
                }
                disk.flush().expect("a flush");
                if paced {
                    settle(&source);
                }
            }
            model
        })
    };
    // The pool fills while the guest writes over what it wrote: the layer
    // holds segments its map no longer reaches when it turns short.
    while rounds.load(Ordering::SeqCst) < 8 && !writing.is_finished() {
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    {
        let source = Arc::clone(&source);
        let state = Arc::clone(&place.record.state);
        thread::spawn(move || {
            for at in 0..12 {
                thread::sleep(Duration::from_secs(5));
                let free = state.lock().expect("record").free();
                eprintln!("virtax-watch {at}: free {free} {:?}", stats(&source, "v-0"));
            }
        });
    }
    let since = Instant::now();
    let mut copied_since: Option<(u64, Instant)> = None;
    // A look that found the layer still and said waiting: its end and what
    // was pushed, and when.
    let mut first_still: Option<(u64, u64, Instant)> = None;
    let drained = loop {
        let now = stats(&source, "v-0");
        // A live layer never keeps room it could give back: it owes
        // nothing, and holds nothing its map no longer reaches. Or it says it
        // waits honestly: its tail lacks more than every return it could
        // still have, the larger of those counted at its last loan and the
        // segments below what is pushed its map no longer reaches now, less
        // what it owes, as `borrow` counts them (the same segments, not
        // two kinds: the larger, not the sum). Nor is it still while it
        // copies, making room, nor for the push's round after (a copy
        // becomes a return only once pushed and checkpointed); nor while the
        // pool holds a segment above its reserve, which the layer may yet be
        // granted (what it gave back itself among them).
        if copied_since.is_none_or(|(copied, _)| copied != now.copied) {
            copied_since = Some((now.copied, Instant::now()));
        }
        let quiet =
            copied_since.is_some_and(|(_, since)| since.elapsed() >= Duration::from_millis(500));
        let settled = now.owed == 0 && now.unreached == 0 && now.pinned.is_empty();
        let said = now.unlent.is_some_and(|(needed, returns)| {
            u64::from(needed) > u64::from(returns).max(now.unreached.saturating_sub(now.owed))
        });
        let still = (settled || said) && quiet && free(&place) <= KEPT;
        let waits = !source.waiting_volumes(Duration::from_secs(1)).is_empty();
        // The looks above are not made at one instant: a hand-over of room
        // (a give-back, the ask, the take) can be straddled by them. So an
        // honest wait is one seen so on two looks at least 500 ms apart, the
        // log's end and what is pushed unchanged between them.
        let held = match (still && waits, first_still) {
            (false, _) => {
                first_still = None;
                false
            }
            (true, Some((end, pushed, since))) if (end, pushed) == (now.end, now.pushed) => {
                since.elapsed() >= Duration::from_millis(500)
            }
            (true, _) => {
                first_still = Some((now.end, now.pushed, Instant::now()));
                false
            }
        };
        if writing.is_finished() || held {
            // The decisions up to the moment it was seen said and settled.
            break (now, source.traced(&LayerName::from("v-0")));
        }
        assert!(
            since.elapsed() < Duration::from_secs(120),
            "the layer drains and gives back by itself, or the guest ends: {now:?}\nits last decisions about room:\n{}",
            source.traced(&LayerName::from("v-0")).join("\n")
        );
        thread::sleep(Duration::from_millis(50));
    };
    let (drained, said) = drained;
    if !writing.is_finished() {
        assert!(
            drained.short || drained.pool_short,
            "the guest waits at a short pool: {drained:?}"
        );
        if outside == Outside::Never {
            // The honest wait: nothing moves while it says it waits.
            thread::sleep(Duration::from_secs(2));
            let later = stats(&source, "v-0");
            assert_eq!(
                (later.end, later.pushed),
                (drained.end, drained.pushed),
                "the layer that says it waits holds still: {later:?}\nits decisions up to when it was seen said and settled:\n{}\nits last decisions about room:\n{}",
                said.join("\n"),
                source.traced(&LayerName::from("v-0")).join("\n")
            );
        }
        hand_back(&place, usize::MAX);
    }
    let model = within_a_minute(
        &place,
        "the guest's writes once room came",
        &source,
        &["v-0"],
        move || writing.join().expect("the writes"),
    );
    settle(&source);
    let now = repaid(&source, "v-0");
    assert_eq!(now.pushed, now.end, "everything written is pushed: {now:?}");
    assert_eq!(now.owed, 0, "and all it borrowed given back: {now:?}");
    assert_eq!(now.escapes, 0, "no write waited out the bound: {now:?}");
    assert!(reserve_whole(&place), "the reserve is whole again: {now:?}");
    model.check(&disk);
    eprintln!(
        "virtax-at-the-reserve cleaned {cleaned} paced {paced}: borrowed {}, log end {}, waited {}",
        now.borrowed,
        now.end,
        !drained.pushed.eq(&drained.end) || drained.short
    );
}

#[test]
fn the_guest_alone_at_the_reserve_borrows_and_drains_paced() {
    at_the_reserve(false, true);
}

#[test]
fn the_guest_alone_at_the_reserve_borrows_and_drains_unpaced() {
    at_the_reserve(false, false);
}

#[test]
fn the_guest_and_the_cleaner_at_the_reserve_borrow_and_drain_paced() {
    at_the_reserve(true, true);
}

#[test]
fn the_guest_and_the_cleaner_at_the_reserve_borrow_and_drain_unpaced() {
    at_the_reserve(true, false);
}

/// The guest and the cleaner at the reserve of a pool a write takes 5 ms to
/// reach: the layer drains and gives back, or the guest waits settled and
/// room from outside lets it end, within the test's bounds, and the log
/// does not grow on end while it waits.
#[test]
fn the_guest_and_the_cleaner_at_the_reserve_of_a_slow_pool_borrow_and_drain() {
    at_the_reserve_slowed(true, false, Duration::from_millis(5), Outside::Comes);
}

/// As above with no room from outside until the layer has done what it can:
/// every write ends by what it frees itself, or, its push lagging into a
/// state that needs more than it can free, it waits, saying so, and holds
/// still; room from outside then lets the writes end.
#[test]
fn the_guest_and_the_cleaner_at_the_reserve_of_a_slow_pool_end_or_wait_saying_so_with_no_room_from_outside()
 {
    at_the_reserve_slowed(true, false, Duration::from_millis(5), Outside::Never);
}

/// At the reserve of a pool a write takes 5 ms to reach, with no room from
/// outside, a guest's write waits while every segment of its log is still
/// partly read (each round writes over the same 2 MiB, and a MiB of six
/// that only a round six later writes over; cleaning held until then), what
/// it reads 8 MiB at most, far within its room: nothing is lent
/// and no checkpoint frees a segment. Its way out is the cleaner, which
/// begins a segment to empty the one read least into: once cleaning goes
/// on, every write ends. The guest stops after its fourth round, once both
/// of the layer's checkpoint slots hold a place, and the push settles before
/// the pool is filled: filled while the push lags the log, or before a
/// checkpoint took its place, as on a host whose timing differs, the layer
/// holds fewer places than its data and its checkpoints need, and waiting
/// for room from outside is then right, which is not this test's state.
#[test]
fn a_write_waiting_where_every_segment_is_partly_read_ends_at_the_reserve_of_a_slow_pool() {
    let place = short_place(16);
    place.set_delay(Duration::from_millis(5));
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a write waiting where every segment is partly read ends at the reserve of a slow pool",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(SIZE);
    source.hold_cleaning(true);
    let rounds = Arc::new(AtomicU64::new(0));
    // The guest stops, from its fourth round on, at the first round at which
    // both checkpoint slots hold a place, until the pool is filled; the push
    // settles meanwhile. The layer then holds a place for all it wrote and for
    // its checkpoints, whatever the host's timing.
    let (arrived, arriving) = std::sync::mpsc::channel::<()>();
    let (filled, filling) = std::sync::mpsc::channel::<()>();
    let writing = {
        let (disk, rounds, engine) = (Arc::clone(&disk), Arc::clone(&rounds), Arc::clone(&source));
        thread::spawn(move || {
            let mut stopped = false;
            for round in 0..40u64 {
                if round >= 4 && !stopped && stats(&engine, "v-0").checkpoint_segments >= 2 {
                    stopped = true;
                    let _ = arrived.send(());
                    filling
                        .recv_timeout(Duration::from_secs(60))
                        .expect("the pool is filled within a minute");
                }
                rounds.store(round, Ordering::SeqCst);
                model.write(&disk, 0, &pattern(round + 2, (2 * MIB) as usize));
                model.write(
                    &disk,
                    (4 + round % 6) * 2 * MIB,
                    &pattern(round + 200, MIB as usize),
                );
                disk.flush().expect("a flush");
            }
            model
        })
    };
    if arriving.recv_timeout(Duration::from_secs(60)).is_err() {
        panic!(
            "the guest did not come, within a minute and its forty rounds, to a round from the fourth on at which both checkpoint slots hold a place: {:?}\nits last decisions about room:\n{}",
            stats(&source, "v-0"),
            source.traced(&LayerName::from("v-0")).join("\n")
        );
    }
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    fill_to(&place, KEPT);
    filled
        .send(())
        .expect("the guest waits for the pool to be filled");
    let mut moving = Moving::traced(&source, "v-0");
    let waiting = loop {
        let now = stats(&source, "v-0");
        // The guest's write waits for room, and the push has nothing more
        // it can do: its tail is lent nothing, or all of it is pushed.
        if now.room_wanted != 0 && (now.unlent.is_some() || now.pushed == now.end) {
            break now;
        }
        assert!(
            !writing.is_finished(),
            "the guest's write comes to wait for room: {now:?}"
        );
        moving.goes_on("the guest's write coming to wait for room", &now);
        thread::sleep(Duration::from_millis(20));
    };
    assert!(
        waiting.unreached == 0 && waiting.borrowed == 0,
        "every segment is partly read, and nothing is lent: {waiting:?}"
    );
    source.hold_cleaning(false);
    let mut moving = Moving::traced(&source, "v-0");
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        assert!(
            now.end < 1 << 30,
            "the log does not grow on end while the guest's write waits: {now:?}"
        );
        moving.goes_on("the guest's writes with no room from outside", &now);
        thread::sleep(Duration::from_millis(20));
    }
    let model = writing.join().expect("the writes");
    settle(&source);
    let now = repaid(&source, "v-0");
    assert_eq!(now.pushed, now.end, "everything written is pushed: {now:?}");
    assert_eq!(now.owed, 0, "and all it borrowed given back: {now:?}");
    assert!(reserve_whole(&place), "the reserve is whole again: {now:?}");
    model.check(&disk);
    eprintln!(
        "virtax-short-partly-read: log end {}",
        stats(&source, "v-0").end
    );
}

/// At the reserve of a pool a write takes 5 ms to reach, with no room from
/// outside, a guest whose live data outgrows the layer's room: each round a
/// MiB that nothing writes over again, until no copy the rules allow makes
/// room for its write. It then waits for room that cannot come, and nothing
/// spins:
/// the log's end and what is pushed stay where they are, cleaning reads
/// nothing, and the engine says the volume waits (`waiting_volumes`, told
/// to the worker). Room from outside, enough for it, lets the writes end.
#[test]
fn a_write_waiting_where_the_layer_holds_more_than_its_room_waits_and_nothing_spins() {
    let place = short_place(16);
    place.set_delay(Duration::from_millis(5));
    let volume = VolumeName::from("v");
    const SIZE: u64 = 64 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a write waiting where the layer holds more than its room waits and nothing spins",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(SIZE);
    let rounds = Arc::new(AtomicU64::new(0));
    let writing = {
        let (disk, rounds) = (Arc::clone(&disk), Arc::clone(&rounds));
        thread::spawn(move || {
            for round in 0..24u64 {
                rounds.store(round, Ordering::SeqCst);
                model.write(&disk, 0, &pattern(round + 2, (2 * MIB) as usize));
                model.write(
                    &disk,
                    (2 + round) * 2 * MIB,
                    &pattern(round + 200, MIB as usize),
                );
                disk.flush().expect("a flush");
            }
            model
        })
    };
    while rounds.load(Ordering::SeqCst) < 4 && !writing.is_finished() {
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    // Waits until the layer holds still with a write waiting: as long as a
    // loaded host takes, failing only on a layer that moves on end.
    let mut moving = Moving::traced(&source, "v-0");
    let mut still: Option<(virtax_storage::engine::LogStats, Instant)> = None;
    let held = loop {
        let now = stats(&source, "v-0");
        let traced = || source.traced(&LayerName::from("v-0")).join("\n");
        assert!(
            !writing.is_finished(),
            "the writes outgrow the room: {now:?}\nits last decisions about room:\n{}",
            traced()
        );
        assert!(
            now.end < 1 << 30,
            "the log does not grow on end: {now:?}\nits last decisions about room:\n{}",
            traced()
        );
        let same = still.as_ref().is_some_and(|(was, _)| {
            (was.end, was.pushed, was.room_wanted) == (now.end, now.pushed, now.room_wanted)
        });
        if !same || now.room_wanted == 0 {
            still = Some((now.clone(), Instant::now()));
        } else if still
            .as_ref()
            .is_some_and(|(_, since)| since.elapsed() >= Duration::from_secs(5))
        {
            break now;
        }
        if same {
            moving = Moving::traced(&source, "v-0");
        } else {
            moving.goes_on("the layer coming to hold still", &now);
        }
        thread::sleep(Duration::from_millis(20));
    };
    // Held still with a write waiting: no copy the rules allow makes room
    // (none leaves room for the write, or makes the tail's loan whole with
    // the next checkpoint's place), whichever it is.
    assert!(held.room_wanted != 0, "a write waits for room: {held:?}");
    let cleaning = held.spent[3];
    thread::sleep(Duration::from_secs(2));
    let later = stats(&source, "v-0");
    assert_eq!(
        (later.end, later.pushed),
        (held.end, held.pushed),
        "the log's end and what is pushed stay: {later:?}"
    );
    assert!(
        later.spent[3].saturating_sub(cleaning) < Duration::from_millis(200),
        "cleaning reads nothing while the write waits: {cleaning:?} then {later:?}"
    );
    assert!(
        source
            .waiting_volumes(Duration::from_secs(1))
            .contains(&volume),
        "the engine says the volume waits"
    );
    // Room from outside: every other layer's segment, with a reserve still
    // kept for what is new, as a worker always keeps one: what the layer is
    // lent comes from it. With none kept, a layer whose log outruns its
    // checkpoints can be granted the whole pool, and then nothing can be
    // lent the tail whose push the checkpoint that gives room back waits
    // for.
    hand_back(&place, usize::MAX);
    place.record.state.lock().expect("record").kept = RESERVE_ONCE_ROOM_CAME;
    let mut moving = Moving::traced(&source, "v-0");
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        moving.goes_on("the guest's writes once room came", &now);
        thread::sleep(Duration::from_millis(20));
    }
    let model = writing.join().expect("the writes");
    settle(&source);
    model.check(&disk);
    eprintln!("virtax-short-full: log end {}", stats(&source, "v-0").end);
}

/// The push held two segments and more behind the guest's writes as the
/// pool fills to its reserve, every segment below what is pushed still
/// partly read (cleaning held until then): the tail is longer than every
/// return, so no loan is lent it. While that lasts the cleaner begins no
/// segment, which would be one more to borrow for, unless the one segment it
/// begins takes enough to make the loan whole; it copies into room the log
/// holds, which adds returns, and the log never grows on end. The
/// write waits, and the engine says the volume waits, or the copies make the
/// tail's loan whole; room from outside, enough for it, lets the writes end.
#[test]
fn a_tail_longer_than_every_return_at_the_reserve_begins_nothing_and_nothing_spins() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 64 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a tail longer than every return at the reserve begins nothing and nothing spins",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    source.hold_cleaning(true);
    let mut model = Model::new(SIZE);
    // 16 MiB read, and a MiB of each 4 written over: no segment below what
    // is pushed is free of what the map reaches, and enough is read that the
    // log's bound lets the writes held below go on.
    for at in 0..8u64 {
        model.write(&disk, at * 2 * MIB, &pattern(at + 1, (2 * MIB) as usize));
    }
    for at in 0..4u64 {
        model.write(&disk, at * 4 * MIB, &pattern(at + 20, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    held.hold();
    for at in 0..3u64 {
        model.write(
            &disk,
            (8 + at) * 2 * MIB,
            &pattern(at + 40, (2 * MIB) as usize),
        );
    }
    disk.flush().expect("a flush");
    fill_to(&place, KEPT);
    held.let_go();
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            for at in 0..4u64 {
                model.write(
                    &disk,
                    (11 + at) * 2 * MIB,
                    &pattern(at + 60, (2 * MIB) as usize),
                );
                disk.flush().expect("a flush");
            }
            model
        })
    };
    let short = |now: &virtax_storage::engine::LogStats| {
        now.unlent
            .is_some_and(|(needed, returns)| needed >= 2 && needed > returns)
    };
    let mut moving = Moving::new();
    let lacking = loop {
        let now = stats(&source, "v-0");
        if short(&now) {
            break now;
        }
        assert!(
            !writing.is_finished(),
            "the tail comes to lack more than every return: {now:?}"
        );
        moving.goes_on("the tail coming to lack its loan", &now);
        thread::sleep(Duration::from_millis(20));
    };
    source.hold_cleaning(false);
    let since = Instant::now();
    let mut before = lacking.clone();
    while since.elapsed() < Duration::from_secs(3) {
        thread::sleep(Duration::from_millis(20));
        let now = stats(&source, "v-0");
        assert!(now.end < 1 << 30, "the log does not grow on end: {now:?}");
        // A segment is begun while the loan is short only to make it whole:
        // once at most, and never again while it stays short.
        if short(&now) {
            assert!(
                now.cleaner_begun_while_short <= lacking.cleaner_begun_while_short + 1,
                "no more than one segment begun while the tail's loan is short: {now:?}"
            );
        }
        before = now;
    }
    if short(&before) {
        assert!(
            source
                .waiting_volumes(Duration::from_secs(1))
                .contains(&volume),
            "the engine says the volume waits: {before:?}"
        );
    }
    hand_back(&place, usize::MAX);
    place.record.state.lock().expect("record").kept = RESERVE_ONCE_ROOM_CAME;
    let mut moving = Moving::new();
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        moving.goes_on("the guest's writes once room came", &now);
        thread::sleep(Duration::from_millis(20));
    }
    let model = writing.join().expect("the writes");
    settle(&source);
    model.check(&disk);
    eprintln!(
        "virtax-short-lagged: log end {}, lacked {:?}, then {:?}",
        stats(&source, "v-0").end,
        lacking.unlent,
        before.unlent
    );
}

/// A tail of segments with no place at a pool at its reserve, longer than
/// the segment below what is pushed the layer's map no longer reaches (its
/// return, owed nothing), and three segments read lightly below it
/// (cleaning held until then): the return is not on its way, as the
/// checkpoint that would give it back waits for the push to reach the log's
/// end, which the tail keeps it from. The cleaner begins a segment that
/// takes the light ones, which makes the tail's loan whole, and every write
/// ends with no room from outside.
#[test]
fn a_return_held_behind_a_tail_with_no_place_is_not_room_on_its_way() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 64 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a return held behind a tail with no place is not room on its way",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    source.hold_cleaning(true);
    let mut model = Model::new(SIZE);
    // A MiB a write, three to a segment: eight segments, written once.
    let write = |model: &mut Model, at: u64, seed: u64| {
        model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
        disk.flush().expect("a flush");
    };
    for at in 0..24u64 {
        write(&mut model, at, at + 1);
    }
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    // While what the push writes is held: the first segment written over
    // whole (a return), two of three of the next three (read lightly), and
    // these nine writes the tail, three whole segments with no place.
    held.hold();
    model = mib_writes_within_a_minute(
        "the tail's writes while the push is held",
        &source,
        &disk,
        model,
        [0u64, 1, 2, 3, 4, 6, 7, 9, 10]
            .iter()
            .map(|at| (*at, at + 100))
            .collect(),
    );
    fill_to(&place, KEPT);
    held.let_go();
    // The guest writes once the layer has seen the pool short, as a look
    // late on a loaded host would else let its writes begin segments first.
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.pool_short || now.short {
            break;
        }
        moving.goes_on("the layer coming to see the pool short", &now);
        thread::sleep(Duration::from_millis(5));
    }
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            for at in 0..3u64 {
                model.write(&disk, (40 + at) * MIB, &pattern(at + 200, MIB as usize));
                disk.flush().expect("a flush");
            }
            model
        })
    };
    let mut moving = Moving::traced(&source, "v-0");
    let lacking = loop {
        let now = stats(&source, "v-0");
        if now
            .unlent
            .is_some_and(|(needed, returns)| returns >= 1 && needed > returns)
        {
            break now;
        }
        assert!(
            !writing.is_finished(),
            "the tail comes to lack more than its return: {now:?}"
        );
        moving.goes_on("the tail coming to lack its loan", &now);
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(lacking.owed, 0, "nothing owed: {lacking:?}");
    source.hold_cleaning(false);
    let mut moving = Moving::traced(&source, "v-0");
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        assert!(now.end < 1 << 30, "the log does not grow on end: {now:?}");
        moving.goes_on("the guest's writes with no room from outside", &now);
        thread::sleep(Duration::from_millis(20));
    }
    let model = writing.join().expect("the writes");
    settle(&source);
    model.check(&disk);
    eprintln!(
        "virtax-short-held-return: log end {}, lacked {:?}",
        stats(&source, "v-0").end,
        lacking.unlent
    );
}

/// The same layer at the reserve, its write waiting for one segment from
/// outside, but the store slowed past a flush's patience as that segment
/// comes: the place's header is written, its flush ends unanswered with the
/// put still on its way, and after the last try the place is given back
/// while the put is in flight, so the engine keeps it back from the pool. The store then
/// answers again and the put lands. Nothing else tells the cluster anything:
/// the place kept back goes back as the layer next asks for one, and the
/// write ends within a bound, not at the next tell of another layer.
#[test]
fn a_place_kept_back_for_a_put_in_flight_goes_back_once_it_lands_and_the_waiting_write_ends() {
    let mut place = short_place(32);
    // A file pool takes every give-back at once: nothing is kept back.
    if place.on_the_file() {
        return;
    }
    // A flush waits twice the patience, 2 s, while a put through the slowed
    // store is on its way for its whole deadline (5 s; through the proxy each
    // try is cut at the client's first byte, 2 s, and asked again): the
    // header's last try ends with its put on its way, on either store.
    if let Some((_, settings)) = place.bucket.as_mut() {
        settings.patience = Duration::from_secs(1);
    }
    let volume = VolumeName::from("v");
    const SIZE: u64 = 64 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a place kept back for a put in flight goes back once it lands",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    source.hold_cleaning(true);
    let mut model = Model::new(SIZE);
    // A MiB a write, three to a segment: eight segments, written once.
    let write = |model: &mut Model, at: u64, seed: u64| {
        model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
        disk.flush().expect("a flush");
    };
    for at in 0..24u64 {
        write(&mut model, at, at + 1);
    }
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    // While the layer looks at no room and the cluster holds its answer to
    // any question for a place: a return, three segments read lightly, the
    // tail of three segments, the pool filled, and two of the guest's writes
    // past the tail, in a segment of their own. Nothing the push writes is
    // held, and nothing waits for the push to ask: whenever it asks for the
    // tail's first place, before the answers are let go or after, it is
    // answered only once the pool is at its reserve.
    source.hold_looks(true);
    place.record.state.lock().expect("record").grants_held = true;
    model = mib_writes_within_a_minute(
        "the tail's writes while the cluster's answers are held",
        &source,
        &disk,
        model,
        [0u64, 1, 2, 3, 4, 6, 7, 9, 10]
            .iter()
            .map(|at| (*at, at + 100))
            .collect(),
    );
    fill_to(&place, KEPT);
    model = mib_writes_within_a_minute(
        "the guest's writes past the tail before the layer sees the pool short",
        &source,
        &disk,
        model,
        vec![(40, 200), (41, 201)],
    );
    let begun = stats(&source, "v-0");
    assert!(
        !begun.short && !begun.pool_short && begun.guest_begun_while_short == 0,
        "the guest's writes went in before the layer saw the pool short: {begun:?}"
    );
    place.record.state.lock().expect("record").grants_held = false;
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.short {
            break;
        }
        moving.goes_on("the push finding the pool short", &now);
        thread::sleep(Duration::from_millis(5));
    }
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, 42 * MIB, &pattern(202, MIB as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 {
            break;
        }
        assert!(!writing.is_finished(), "the third write waits: {now:?}");
        moving.goes_on("the third write coming to wait", &now);
        thread::sleep(Duration::from_millis(5));
    }
    source.hold_looks(false);
    source.hold_cleaning(false);
    // Waits until the layer holds still with the write waiting, said: as
    // long as a loaded host takes, failing only on a layer that moves on end.
    let mut moving = Moving::traced(&source, "v-0");
    let mut still: Option<(virtax_storage::engine::LogStats, Instant)> = None;
    let waits = loop {
        let now = stats(&source, "v-0");
        assert!(now.end < 1 << 30, "the log does not grow on end: {now:?}");
        assert!(!writing.is_finished(), "the write waits for room: {now:?}");
        let said = source.waiting_volumes(Duration::from_secs(1)) == vec![volume.clone()];
        let same = still
            .as_ref()
            .is_some_and(|(was, _)| (was.end, was.pushed) == (now.end, now.pushed));
        if !same {
            still = Some((now.clone(), Instant::now()));
        } else if said
            && still
                .as_ref()
                .is_some_and(|(_, since)| since.elapsed() > Duration::from_secs(2))
        {
            break now;
        }
        moving.goes_on("the write coming to wait, said", &now);
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        waits.unlent.map(|(needed, returns)| needed > returns),
        Some(true),
        "its tail lacks more than it gives back: {waits:?}"
    );
    let given_back = stats(&source, "v-0");
    // Every request answered after 4.5 s.
    place.set_delay(Duration::from_millis(4500));
    hand_back(&place, 1);
    // The grant's header is tried four times, each flush ending after 2 s;
    // the last ends with its put on its way, and the place is given back
    // then: kept back from the pool.
    let slowed = Instant::now();
    while source.kept_back() == 0 {
        assert!(
            slowed.elapsed() < Duration::from_secs(60),
            "a place is kept back for a put on its way: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !writing.is_finished(),
        "the write waits while the store is slow"
    );
    place.set_delay(Duration::ZERO);
    let landed = Instant::now();
    let mut moving = Moving::traced(&source, "v-0");
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        assert!(
            landed.elapsed() < Duration::from_secs(10),
            "the write ends within 10 s of the store answering again: {now:?} (before the place came: {given_back:?})\nits last decisions about room:\n{}",
            source.traced(&LayerName::from("v-0")).join("\n")
        );
        moving.goes_on("the write once the store answers again", &now);
        thread::sleep(Duration::from_millis(20));
    }
    let model = writing.join().expect("the writes");
    settle(&source);
    model.check(&disk);
}

/// As above, with the push a segment behind when the pool reaches its
/// reserve (its question for the tail's first place answered only then)
/// and the guest's first two writes past the tail appended before the layer
/// sees the pool short (the worker's room not looked at, no place refused it
/// yet): they begin a segment of their own, and the third waits. Copied in
/// steps of 256 KiB, about 3.8 MiB to a segment, what the layer holds would
/// fit in the eight segments it holds; reaching that takes a ninth place on
/// the way. A loan places the whole tail at once: with four segments to
/// place and two returns, each segment the cleaner begins empties about one
/// and a third of the light ones and is one more to place, so the returns
/// never reach what is needed. The write waits for room from outside and
/// nothing spins: the log's end and what is pushed hold still, and the
/// engine says the volume waits. One segment from outside lets every write
/// end.
#[test]
fn a_layer_a_segment_short_of_its_room_when_its_push_lagged_waits_for_one_from_outside() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 64 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a layer a segment short of its room when its push lagged waits for one from outside",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    source.hold_cleaning(true);
    let mut model = Model::new(SIZE);
    // A MiB a write, three to a segment: eight segments, written once.
    let write = |model: &mut Model, at: u64, seed: u64| {
        model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
        disk.flush().expect("a flush");
    };
    for at in 0..24u64 {
        write(&mut model, at, at + 1);
    }
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    // While the layer looks at no room and the cluster holds its answer to
    // any question for a place: a return, three segments read lightly, the
    // tail of three segments, the pool filled, and two of the guest's writes
    // past the tail, in a segment of their own. Nothing the push writes is
    // held, and nothing waits for the push to ask: whenever it asks for the
    // tail's first place, before the answers are let go or after, it is
    // answered only once the pool is at its reserve.
    source.hold_looks(true);
    place.record.state.lock().expect("record").grants_held = true;
    model = mib_writes_within_a_minute(
        "the tail's writes while the cluster's answers are held",
        &source,
        &disk,
        model,
        [0u64, 1, 2, 3, 4, 6, 7, 9, 10]
            .iter()
            .map(|at| (*at, at + 100))
            .collect(),
    );
    fill_to(&place, KEPT);
    model = mib_writes_within_a_minute(
        "the guest's writes past the tail before the layer sees the pool short",
        &source,
        &disk,
        model,
        vec![(40, 200), (41, 201)],
    );
    let begun = stats(&source, "v-0");
    assert!(
        !begun.short && !begun.pool_short && begun.guest_begun_while_short == 0,
        "the guest's writes went in before the layer saw the pool short: {begun:?}"
    );
    place.record.state.lock().expect("record").grants_held = false;
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.short {
            break;
        }
        moving.goes_on("the push finding the pool short", &now);
        thread::sleep(Duration::from_millis(5));
    }
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, 42 * MIB, &pattern(202, MIB as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 {
            break;
        }
        assert!(!writing.is_finished(), "the third write waits: {now:?}");
        moving.goes_on("the third write coming to wait", &now);
        thread::sleep(Duration::from_millis(5));
    }
    source.hold_looks(false);
    source.hold_cleaning(false);
    // Waits until the layer holds still with the write waiting, said: as
    // long as a loaded host takes, failing only on a layer that moves on end.
    let mut moving = Moving::traced(&source, "v-0");
    let mut still: Option<(virtax_storage::engine::LogStats, Instant)> = None;
    let waits = loop {
        let now = stats(&source, "v-0");
        assert!(now.end < 1 << 30, "the log does not grow on end: {now:?}");
        assert!(!writing.is_finished(), "the write waits for room: {now:?}");
        let said = source.waiting_volumes(Duration::from_secs(1)) == vec![volume.clone()];
        let same = still
            .as_ref()
            .is_some_and(|(was, _)| (was.end, was.pushed) == (now.end, now.pushed));
        if !same {
            still = Some((now.clone(), Instant::now()));
        } else if said
            && still
                .as_ref()
                .is_some_and(|(_, since)| since.elapsed() > Duration::from_secs(2))
        {
            break now;
        }
        moving.goes_on("the write coming to wait, said", &now);
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        waits.unlent.map(|(needed, returns)| needed > returns),
        Some(true),
        "its tail lacks more than it gives back: {waits:?}"
    );
    // The ninth place the way to the end state takes.
    hand_back(&place, 1);
    let model = within_a_minute(
        &place,
        "the guest's write once a segment came",
        &source,
        &["v-0"],
        move || writing.join().expect("the writes"),
    );
    settle(&source);
    model.check(&disk);
    eprintln!(
        "virtax-short-begun-before-short: {:?}",
        stats(&source, "v-0")
    );
}

/// Many live layers on one worker at the reserve, written on at once with
/// no room from outside: each pushes all it writes and gives back all it
/// borrowed by itself; their writes go on, or wait until room comes.
#[test]
fn live_layers_at_the_reserve_all_drain() {
    const LAYERS: u64 = 4;
    let place = short_place(48);
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let mut disks = Vec::new();
    for at in 0..LAYERS {
        let name = format!("v{at}");
        place.record.put(
            &name,
            4 * MIB,
            &[],
            Some(&format!("{name}-0")),
            Some("worker-0"),
        );
        let disk = source.warm(&VolumeName::from(name.as_str())).expect("warm");
        let mut model = Model::new(4 * MIB);
        scribble(&mut model, &disk, at + 1, 30);
        disk.flush().expect("a flush");
        disks.push((name, disk, model));
    }
    settle(&source);
    let names: Vec<String> = disks
        .iter()
        .map(|(name, _, _)| format!("{name}-0"))
        .collect();
    let watched: Vec<(&Arc<Engine>, &str)> =
        names.iter().map(|name| (&source, name.as_str())).collect();
    let _watch = watch(
        "layers at a short pool",
        Duration::from_secs(200),
        &place,
        &watched,
    );
    let rounds = Arc::new(AtomicU64::new(0));
    let writing = {
        let rounds = Arc::clone(&rounds);
        thread::spawn(move || {
            thread::scope(|scope| {
                for (_, disk, model) in &mut disks {
                    let rounds = Arc::clone(&rounds);
                    scope.spawn(move || {
                        for round in 0..20u64 {
                            rounds.fetch_add(1, Ordering::SeqCst);
                            overwrite(model, disk, 1, MIB);
                            model.write(
                                disk,
                                (round % 3) * MIB,
                                &pattern(round + 9, (128 << 10) as usize),
                            );
                            disk.flush().expect("a flush");
                        }
                    });
                }
            });
            disks
        })
    };
    while rounds.load(Ordering::SeqCst) < 16 && !writing.is_finished() {
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    let since = Instant::now();
    loop {
        let still = names.iter().all(|name| {
            let now = stats(&source, name);
            settled_or_said(&now)
        });
        let waits = !source.waiting_volumes(Duration::from_secs(1)).is_empty();
        if writing.is_finished() || (still && waits) {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(120),
            "the layers drain and give back by themselves, or their writes end: {:?}",
            names
                .iter()
                .map(|name| stats(&source, name))
                .collect::<Vec<_>>()
        );
        thread::sleep(Duration::from_millis(50));
    }
    hand_back(&place, usize::MAX);
    let disks = within_a_minute(
        &place,
        "the layers' writes once room came",
        &source,
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
        move || writing.join().expect("the writes"),
    );
    settle(&source);
    for (name, disk, model) in &disks {
        let now = repaid(&source, &format!("{name}-0"));
        assert_eq!(now.pushed, now.end, "{name} pushes all it writes: {now:?}");
        assert_eq!(now.owed, 0, "{name} gave back what it borrowed: {now:?}");
        model.check(disk);
    }
    assert!(reserve_whole(&place), "the reserve is whole again");
}

/// A grant asked of a pool whose reserve is gone too: the guest's writes
/// wait, say so, and the push asks no more than every tenth of a second;
/// room from outside lets them go on.
#[test]
fn at_a_pool_with_no_reserve_left_writes_wait_without_spinning() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let asked = Arc::new(AtomicU64::new(0));
    let counting = Arc::new(Asks {
        inner: place.record.view("worker-0"),
        asked: Arc::clone(&asked),
    });
    let source = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: counting,
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    source.hold_cleaning(true);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    scribble(&mut model, &disk, 6, 50);
    disk.flush().expect("a flush");
    settle(&source);
    fill_to(&place, 0);
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            for round in 0..20u64 {
                model.write(&disk, 0, &pattern(round + 1, (2 * MIB) as usize));
            }
            disk.flush().expect("a flush");
            model
        })
    };
    let since = Instant::now();
    while source.waiting_volumes(Duration::from_secs(1)).is_empty() {
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the volume says it waits"
        );
        thread::sleep(Duration::from_millis(50));
    }
    let before = asked.load(Ordering::SeqCst);
    thread::sleep(Duration::from_secs(2));
    let asks = asked.load(Ordering::SeqCst) - before;
    assert!(
        asks <= 40,
        "{asks} grants asked in 2 s while nothing can be granted"
    );
    assert!(!writing.is_finished(), "the writes wait");
    hand_back(&place, usize::MAX);
    {
        let source = Arc::clone(&source);
        let state = Arc::clone(&place.record.state);
        thread::spawn(move || {
            for at in 0..6 {
                thread::sleep(Duration::from_secs(5));
                let free = state.lock().expect("record").free();
                eprintln!("virtax-watch {at}: free {free} {:?}", stats(&source, "v-0"));
            }
        });
    }
    let model = within_a_minute(
        &place,
        "the writes once room came",
        &source,
        &["v-0"],
        move || writing.join().expect("the writes"),
    );
    settle(&source);
    model.check(&disk);
}

/// Counts the grants and loans asked of the cluster.
struct Asks {
    inner: Arc<View>,
    asked: Arc<AtomicU64>,
}

impl Cluster for Asks {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }
    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.inner.segment(layer)
    }
    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.inner.lend(layer, count, returns)
    }
    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }
    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }
    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        self.inner.tell(told);
    }
}

/// A pool that runs short a segment at a time, as another layer takes them,
/// while LAYERS live layers write: `paced`, each settles after each round;
/// `cleaned`, small writes besides that the cleaner copies. Once the pool is
/// seen short no guest's write begins a segment with no place, no layer keeps
/// room it could give back, and whatever was written over comes back with no
/// room from outside. A layer may come to rest with its tail lent nothing
/// and not pushed while its guest writes nothing (paced, it waits for the
/// settle): a segment of its own, light enough to copy into the tail, would
/// make the return the loan lacks, but the cleaner copies for room only while
/// a write waits. That quiet layer is the subject of the pull request that
/// follows; here it is taken as a layer that waits and says so, and room
/// from outside lets it end.
fn gradually_short(paced: bool, cleaned: bool) {
    use std::io::Write;
    const LAYERS: u64 = 4;
    let place = short_place(48);
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let mut disks = Vec::new();
    for at in 0..LAYERS {
        let name = format!("v{at}");
        place.record.put(
            &name,
            4 * MIB,
            &[],
            Some(&format!("{name}-0")),
            Some("worker-0"),
        );
        let disk = source.warm(&VolumeName::from(name.as_str())).expect("warm");
        let mut model = Model::new(4 * MIB);
        scribble(&mut model, &disk, at + 1, 30);
        disk.flush().expect("a flush");
        disks.push((name, disk, model));
    }
    settle(&source);
    let names: Vec<String> = disks
        .iter()
        .map(|(name, _, _)| format!("{name}-0"))
        .collect();
    let watched: Vec<(&Arc<Engine>, &str)> =
        names.iter().map(|name| (&source, name.as_str())).collect();
    let _watch = watch(
        "layers at a short pool",
        Duration::from_secs(200),
        &place,
        &watched,
    );
    let writing = {
        let source = Arc::clone(&source);
        let names = names.clone();
        let dumped = AtomicBool::new(false);
        thread::spawn(move || {
            thread::scope(|scope| {
                for (_, disk, model) in &mut disks {
                    let (source, names, dumped) = (&source, &names, &dumped);
                    scope.spawn(move || {
                        for round in 0..30u64 {
                            overwrite(model, disk, 1, MIB);
                            if cleaned {
                                model.write(
                                    disk,
                                    (round % 3) * MIB,
                                    &pattern(round + 9, (128 << 10) as usize),
                                );
                            }
                            disk.flush().expect("a flush");
                            if paced && !source.settle(Duration::from_secs(60)) {
                                // One dump for the writers that wait alike.
                                if !dumped.swap(true, Ordering::AcqRel) {
                                    let all: Vec<_> =
                                        names.iter().map(|name| stats(source, name)).collect();
                                    let _ = writeln!(
                                        std::io::stderr(),
                                        "the engine did not settle within a minute: {all:?}"
                                    );
                                    for name in names {
                                        let _ = writeln!(
                                            std::io::stderr(),
                                            "{name}'s last decisions about room:\n{}",
                                            source
                                                .traced(&LayerName::from(name.as_str()))
                                                .join("\n")
                                        );
                                    }
                                }
                                panic!("the engine did not settle");
                            }
                        }
                    });
                }
            });
            disks
        })
    };
    // Another layer takes one free segment at a time, down to the reserve.
    while free(&place) > KEPT && !writing.is_finished() {
        fill_to(&place, free(&place) - 1);
        thread::sleep(Duration::from_millis(10));
    }
    fill_to(&place, KEPT);
    let since = Instant::now();
    // From the look that sees the pool short no guest's write begins a
    // segment with no place; the cleaner may, moving what it empties.
    // Measured besides, per spell of being short: what the cleaner began
    // beside what was emptied (unreached, or given back since). Measured besides, for the report: the largest of
    // those tails, and the layers that waited lent nothing (unlent).
    let mut first: Vec<Option<(u64, u64, u64)>> = vec![None; names.len()];
    let mut largest_first = 0;
    let mut short_spells = 0u64;
    let mut seen_short = false;
    let mut unlent = vec![false; names.len()];
    let mut beyond_give_back = vec![false; names.len()];
    let (mut cleaner_begun, mut cleaner_emptied, mut cleaner_ahead) = (0u64, 0u64, 0u64);
    let mut silent: Vec<Option<Instant>> = vec![None; names.len()];
    let mut said: Option<&str> = None;
    let mut before: Vec<Option<virtax_storage::engine::LogStats>> = vec![None; names.len()];
    loop {
        let all: Vec<_> = names.iter().map(|name| stats(&source, name)).collect();
        for (at, now) in all.iter().enumerate() {
            // The engine sees the pool short by a look (pool_short) or by a
            // grant refused at the reserve (short); a spell is counted when
            // any layer sees a new one.
            seen_short |= now.pool_short || now.short;
            short_spells = short_spells.max(now.short_spells);
            if !now.pool_short {
                first[at] = None;
                continue;
            }
            unlent[at] |= now.unlent.is_some();
            // A look that found the pool no longer short, unseen between
            // two samples, begins another spell.
            // C: a guest's write begins no segment with no place while the
            // layer sees the pool short.
            assert_eq!(
                now.guest_begun_while_short, 0,
                "layer {at}'s guest began a segment with no place while the pool was short: before {:?}, now {all:?}",
                before[at]
            );
            // What the layer empties counts once it is unreached, and stays
            // counted once a checkpoint has given it back.
            let emptied = now.unreached + now.given_back.len() as u64;
            let (cleaner, since) = match first[at] {
                Some((spell, cleaner, since)) if spell == now.short_spells => (cleaner, since),
                _ => {
                    largest_first = largest_first.max(now.unplaced);
                    beyond_give_back[at] |= now.unplaced > now.unreached;
                    first[at] = Some((now.short_spells, now.cleaner_begun_while_short, emptied));
                    (now.cleaner_begun_while_short, emptied)
                }
            };
            cleaner_begun = cleaner_begun.max(now.cleaner_begun_while_short);
            cleaner_emptied = cleaner_emptied.max(emptied.saturating_sub(since));
            cleaner_ahead = cleaner_ahead.max(
                (now.cleaner_begun_while_short - cleaner)
                    .saturating_sub(emptied.saturating_sub(since)),
            );
            before[at] = Some(now.clone());
        }
        // A push that waits for a segment and says nothing of a loan it was
        // refused is a stall.
        for (at, now) in all.iter().enumerate() {
            match now.starved && now.unlent.is_none() {
                true => {
                    let began = *silent[at].get_or_insert_with(Instant::now);
                    assert!(
                        began.elapsed() < Duration::from_secs(10),
                        "layer {at}'s push has waited for a segment for 10 s and says no loan was refused it: {all:?}"
                    );
                }
                false => silent[at] = None,
            }
        }
        // A quiet layer: its tail lent nothing and not pushed, no write of its
        // own waiting to make the room (see above).
        let quiet = |now: &virtax_storage::engine::LogStats| {
            now.starved
                && now.pushed < now.end
                && now.unlent.is_some_and(|(needed, returns)| needed > returns)
        };
        let still = all.iter().all(|now| {
            (now.owed == 0 && now.unreached == 0 && now.pinned.is_empty()) || quiet(now)
        });
        // Every layer has given back what it could, and one waits and says
        // so: a write waiting, or a push lent nothing (unlent).
        let waits = !source.waiting_volumes(Duration::from_secs(1)).is_empty();
        let starved_unlent = all.iter().any(|now| now.starved && now.unlent.is_some());
        if writing.is_finished() {
            break;
        }
        if still && (waits || starved_unlent) {
            said = Some(match (waits, starved_unlent) {
                (true, false) => "a-write-waiting",
                (false, true) => "a-push-lent-nothing",
                _ => "both",
            });
            if starved_unlent {
                let _ = writeln!(std::io::stderr(), "GIVEN for a push lent nothing: {all:?}");
            }
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(120),
            "every layer drains and gives back by itself, or the writes end: {all:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    hand_back(&place, usize::MAX);
    let disks = within_a_minute(
        &place,
        "the writes once room came",
        &source,
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
        move || writing.join().expect("the writes"),
    );
    settle(&source);
    for (name, disk, model) in &disks {
        let now = repaid(&source, &format!("{name}-0"));
        assert_eq!(now.pushed, now.end, "{name} pushes all it writes: {now:?}");
        assert_eq!(now.owed, 0, "{name} gave back what it borrowed: {now:?}");
        model.check(disk);
    }
    assert!(reserve_whole(&place), "the reserve is whole again");
    assert!(
        seen_short,
        "the engine saw the pool short while the layers wrote"
    );
    let count = |seen: &[bool]| seen.iter().filter(|seen| **seen).count();
    // Straight to stderr, past the harness's capture, for the loaded runs.
    let _ = writeln!(
        std::io::stderr(),
        "GRADUAL paced={paced} cleaned={cleaned} short_spells={short_spells} largest_first_short_tail={largest_first} layers_beyond_give_back={} layers_unlent={} of {} cleaner_begun_while_short={cleaner_begun} emptied_in_a_spell={cleaner_emptied} cleaner_most_ahead={cleaner_ahead} room_given_for={}",
        count(&beyond_give_back),
        count(&unlent),
        names.len(),
        said.unwrap_or("the-writes-ended")
    );
}

#[test]
fn a_pool_short_by_degrees_paced_with_the_cleaner() {
    gradually_short(true, true);
}

#[test]
fn a_pool_short_by_degrees_unpaced_with_the_cleaner() {
    gradually_short(false, true);
}

#[test]
fn a_pool_short_by_degrees_paced_the_guest_alone() {
    gradually_short(true, false);
}

#[test]
fn a_pool_short_by_degrees_unpaced_the_guest_alone() {
    gradually_short(false, false);
}

/// A pool that turns short in one step under a layer that only grows, its
/// tail unplaced: it is lent nothing, ever; it waits, saying how many
/// segments it needs and that it would give back none; nothing spins; room
/// from outside lets it go on.
#[test]
fn a_layer_that_only_grows_is_lent_nothing_and_says_what_it_waits_for() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 32 * MIB, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(32 * MIB);
    for at in 0..6u64 {
        model.write(&disk, at * 2 * MIB, &pattern(at + 1, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    fill_to(&place, KEPT);
    held.let_go();
    let since = Instant::now();
    let waiting = loop {
        let now = stats(&source, "v-0");
        if now.unlent.is_some() {
            break now;
        }
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the layer says what it waits for: {now:?}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    let (needed, returns) = waiting.unlent.expect("what it waits for");
    assert!(
        needed > 0 && returns == 0,
        "it needs {needed} and would give back {returns}"
    );
    assert_eq!(
        waiting.borrowed, 0,
        "a layer that only grows is lent nothing: {waiting:?}"
    );
    thread::sleep(Duration::from_secs(2));
    let still = stats(&source, "v-0");
    assert_eq!(still.borrowed, 0, "{still:?}");
    assert!(still.pushed < still.end, "it waits: {still:?}");
    hand_back(&place, usize::MAX);
    // Room from outside: the push goes on, and the cleaner, which the pool's
    // room lets copy again, may append to the log after a settle has seen
    // its end; what is asked is that the pool comes to have all of it.
    let since = Instant::now();
    let done = loop {
        settle(&source);
        let now = stats(&source, "v-0");
        if now.pushed == now.end {
            break now;
        }
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the pool comes to have all of the log: {now:?}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(done.borrowed, 0, "{done:?}");
    model.check(&disk);
}

/// A layer that writes over itself, at a pool with nothing above the
/// reserve: its tail lacks three places, it holds one segment its map no
/// longer reaches, and of the tail only the newest write is reached. It is
/// lent the tail, as the checkpoint at its end gives back more than that;
/// its writes reach the pool, the loan is repaid, and the reserve is whole.
#[test]
fn a_tail_the_map_mostly_no_longer_reaches_is_lent() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    source.hold_cleaning(true);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    // A write of 2 MiB fills a segment of its own. Pushed and checkpointed
    // with both slots placed: the newest write's segment held, the rest
    // given back.
    for round in 0..12u64 {
        model.write(&disk, 0, &pattern(round + 100, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    source.hold_checkpoints(true);
    // The tail: four segments more, the push held in the first of them.
    held.hold();
    for round in 0..4u64 {
        model.write(&disk, 0, &pattern(round + 10, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    fill_to(&place, KEPT);
    source.hold_checkpoints(false);
    held.let_go();
    let since = Instant::now();
    loop {
        let now = stats(&source, "v-0");
        if now.borrowed > 0 {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "a tail the map mostly no longer reaches is lent: {now:?}"
        );
        fill_to(&place, KEPT);
        thread::sleep(Duration::from_millis(20));
    }
    let now = repaid(&source, "v-0");
    assert_eq!(now.pushed, now.end, "everything written is pushed: {now:?}");
    assert_eq!(now.owed, 0, "and all it borrowed given back: {now:?}");
    assert!(reserve_whole(&place), "the reserve is whole again: {now:?}");
    model.check(&disk);
}

/// As above, the tail's newest write written over by zeros (a batch with no
/// payload, in the segment the log ends in): that segment holds nothing the
/// map reaches, but the next writes go there, so it is not counted among
/// what the loan gives back. Lent, then written into there, the layer repays
/// the loan and the reserve is whole again.
#[test]
fn the_segment_a_lent_tail_ends_in_is_not_counted_on() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    source.hold_cleaning(true);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    for round in 0..12u64 {
        model.write(&disk, 0, &pattern(round + 100, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    source.hold_checkpoints(true);
    held.hold();
    for round in 0..4u64 {
        model.write(&disk, 0, &pattern(round + 10, (2 * MIB) as usize));
    }
    disk.write_zeroes(0, 2 * MIB).expect("zeros");
    model.bytes[..(2 * MIB) as usize].fill(0);
    disk.flush().expect("a flush");
    fill_to(&place, KEPT);
    source.hold_checkpoints(false);
    held.let_go();
    let since = Instant::now();
    loop {
        let now = stats(&source, "v-0");
        if now.borrowed > 0 {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the tail is lent: {now:?}"
        );
        fill_to(&place, KEPT);
        thread::sleep(Duration::from_millis(20));
    }
    let lent: Vec<String> = source
        .traced(&LayerName::from("v-0"))
        .into_iter()
        .filter(|line| line.contains(" lend "))
        .collect();
    // Each loan lent asks for the segment the log ends in, and counts every
    // other segment of the tail (all written over), never that one: however
    // much of the tail was placed by the time it was asked. What it holds
    // below the push is as the push stood then, so its count is not asked.
    let landed: Vec<(Vec<u32>, usize, u32)> =
        lent.iter().filter_map(|line| loan_of(line)).collect();
    assert!(!landed.is_empty(), "a loan lent: {lent:?}");
    for (wanted, tail, ends_in) in &landed {
        assert!(
            wanted.contains(ends_in),
            "the loan asks for the segment the log ends in ({ends_in}): {lent:?}"
        );
        assert_eq!(
            *tail,
            wanted.len() - 1,
            "the segment the log ends in is not among the returns: {lent:?}"
        );
    }
    // A write into the segment the log ends in: reached again.
    model.write(&disk, 4 * MIB, &pattern(77, MIB as usize));
    disk.flush().expect("a flush");
    let now = repaid(&source, "v-0");
    assert_eq!(now.pushed, now.end, "everything written is pushed: {now:?}");
    assert_eq!(now.owed, 0, "and all it borrowed given back: {now:?}");
    assert!(reserve_whole(&place), "the reserve is whole again: {now:?}");
    model.check(&disk);
}

/// A loan's trace line, "lend [13, 14, 15] on 4 returns (2 held below the
/// push + 2 of the tail; the log ends in 15): lent 3", once it lent: the
/// segments it asked for, how many of the tail it counted, and the segment
/// the log ends in. None for a line of a loan that lent nothing.
fn loan_of(line: &str) -> Option<(Vec<u32>, usize, u32)> {
    let (_, rest) = line.split_once("lend [")?;
    let (wanted, rest) = rest.split_once(']')?;
    let wanted: Vec<u32> = wanted
        .split(", ")
        .map(|ordinal| ordinal.parse().ok())
        .collect::<Option<_>>()?;
    let (_, rest) = rest.split_once(" + ")?;
    let (tail, rest) = rest.split_once(" of the tail; the log ends in ")?;
    let (ends_in, lent) = rest.split_once("): lent ")?;
    (lent.trim().parse::<usize>().ok()? > 0).then_some(())?;
    Some((wanted, tail.parse().ok()?, ends_in.parse().ok()?))
}

/// How far the pool has layer v-0, as its writer last told.
fn pushed_through(place: &Place) -> u64 {
    place
        .record
        .told()
        .iter()
        .filter_map(|told| match told {
            Told::Pushed { layer, through, .. } if layer.as_str() == "v-0" => Some(*through),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

/// What each place `layer` holds in the record holds, by its header: its
/// kind and ordinal.
fn held_kinds(place: &Place, layer: &LayerName) -> Vec<(u64, SegmentKind, u32)> {
    place
        .record
        .places_of(&AnyLayer::Disk(layer.clone()))
        .into_iter()
        .filter_map(|(_, at)| {
            let mut block = vec![0; virtax_storage::engine::BLOCK];
            place.pool_read(at, &mut block);
            let header = virtax_storage::engine::SegmentHeader::decode(&block).ok()?;
            Some((at, header.kind, header.ordinal))
        })
        .collect()
}

/// How many of the places `layer` holds in the record hold its map, as a
/// layer made whole writes it.
fn map_places(place: &Place, layer: &LayerName) -> usize {
    held_kinds(place, layer)
        .into_iter()
        .filter(|(_, kind, _)| *kind == SegmentKind::Map)
        .count()
}

/// How a layer that was lent segments ends here, as soon as a loan is seen.
#[derive(Clone, Copy, Debug)]
enum Ending {
    Released,
    Dropped,
    Crashed,
    KeptForAFollower,
}

/// A layer lent segments at a pool that turned short in one step under a
/// tail, over segments it wrote over, then ended as `ending` while the loan
/// may still be open: nothing is left owed, the reserve is whole again once
/// the layer goes on wherever it goes on, and it reads as written.
fn a_loan_meets(ending: Ending) {
    for attempt in 0..10 {
        if a_loan_met(ending) {
            return;
        }
        eprintln!("attempt {attempt}: the layer was not lent; again");
    }
    panic!("{ending:?}: no loan in ten attempts");
}

/// One attempt of [`a_loan_meets`]: false when the layer was never lent,
/// as when the band said the pool short early enough that grants placed the
/// whole tail.
fn a_loan_met(ending: Ending) -> bool {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    let live = LayerName::from("v-0");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    for round in 0..12u64 {
        model.write(&disk, 0, &pattern(round + 1, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    if matches!(ending, Ending::KeptForAFollower) {
        assert!(source.keep_log_for(&volume, &live, 0, Duration::from_secs(600)));
    }
    held.hold();
    for round in 0..3u64 {
        model.write(&disk, 0, &pattern(round + 50, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    fill_to(&place, KEPT);
    held.let_go();
    let since = Instant::now();
    while stats(&source, "v-0").borrowed == 0 {
        if since.elapsed() > Duration::from_secs(180) {
            // The attempt is dropped, and undone: the room taken to make the
            // pool short is given back, so the layer places its tail and
            // settles, and the next attempt begins at a pool that is not.
            hand_back(&place, usize::MAX);
            assert!(
                source.settle(Duration::from_secs(60)),
                "an attempt never lent settles once its pool is not short: {:?}",
                stats(&source, "v-0")
            );
            return false;
        }
        // The other layer takes the room the writer gives back meanwhile, so
        // the pool stays short: with a store's latency the writer's own
        // give-back can come before its tail asks for room, and then the
        // tail is placed on it and nothing is lent.
        fill_to(&place, KEPT);
        thread::sleep(Duration::from_millis(1));
    }
    let mut reached_at_drop = None;
    let carried = match ending {
        Ending::Released => {
            let destination = place.worker("worker-1");
            destination
                .follow(&volume, Some(pushed_through(&place)))
                .expect("a follow");
            let released = source
                .release(&volume, Duration::from_secs(180))
                .expect("a release");
            destination
                .follow(&volume, Some(released.tail.end))
                .expect("the release's follow");
            {
                let mut state = place.record.state.lock().expect("record");
                for segment in &mut state.segments {
                    if let Use::Held { by, layer } = &mut segment.usage
                        && by.as_str() == "worker-0"
                        && *layer == AnyLayer::Disk(live.clone())
                    {
                        *by = NodeName::from("worker-1");
                    }
                }
                if let Some(volume) = state.volumes.get_mut(&volume) {
                    volume.open = Some(NodeName::from("worker-1"));
                }
            }
            let taken = destination
                .take_over(&volume, &released.tail, false)
                .expect("a take over");
            let opened = stats(&destination, "v-0");
            assert!(
                opened.owed >= opened.unreached,
                "what the worker it left was lent is owed here: {opened:?}"
            );
            source.give_up_volume(&volume).expect("given up");
            model.check(&taken);
            settle(&destination);
            Some((destination, taken))
        }
        Ending::Dropped => {
            reached_at_drop = Some(
                stats(&source, "v-0")
                    .live
                    .into_keys()
                    .collect::<BTreeSet<u32>>(),
            );
            source.drop_volume(&volume).expect("a drop");
            settle(&source);
            None
        }
        Ending::Crashed => {
            let _ = source.stop();
            let again = place.worker("worker-0");
            let disk = again.warm(&volume).expect("warm after the crash");
            let opened = stats(&again, "v-0");
            assert!(
                opened.owed >= opened.unreached,
                "a loan made before the restart is owed again: {opened:?}"
            );
            settle(&again);
            let now = repaid(&again, "v-0");
            assert_eq!(now.pushed, now.end, "{now:?}");
            Some((again, disk))
        }
        Ending::KeptForAFollower => {
            settle(&source);
            let now = repaid(&source, "v-0");
            assert_eq!(
                now.owed, 0,
                "what was kept for a follower went first: {now:?}"
            );
            Some((Arc::clone(&source), disk))
        }
    };
    let engine = carried.as_ref().map(|(engine, _)| Arc::clone(engine));
    if let Some((engine, disk)) = carried {
        model.check(&disk);
        let now = repaid(&engine, "v-0");
        assert_eq!(now.owed, 0, "{ending:?}: nothing owed: {now:?}");
    }
    // A layer dropped is made whole, and the places its map takes then
    // come out of all of the pool, what is kept for what is new among it:
    // they are not a loan, and nothing repays them.
    let since = Instant::now();
    while free(&place) + map_places(&place, &live) < KEPT {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "{ending:?}: the reserve is whole again: {} free, {} for the map; {:?}; the first engine: {:?}; v-0 holds {:?}",
            free(&place),
            map_places(&place, &live),
            engine.as_ref().map(|engine| stats(engine, "v-0")),
            source.log_stats(&live),
            place
                .record
                .state
                .lock()
                .expect("record")
                .segments
                .iter()
                .filter(|segment| segment.layer() == Some(&AnyLayer::Disk(live.clone())))
                .map(|segment| (segment.at, segment.usage.clone()))
                .collect::<Vec<_>>()
        );
        thread::sleep(Duration::from_millis(20));
    }
    // And the layer made whole keeps of its log only what its map reaches:
    // a segment lent it, or one it would have given back, is not kept.
    if let Some(reached) = reached_at_drop {
        let kept: Vec<u32> = held_kinds(&place, &live)
            .into_iter()
            .filter(|(_, kind, _)| *kind == SegmentKind::Log)
            .map(|(_, _, ordinal)| ordinal)
            .collect();
        assert!(
            kept.iter().all(|ordinal| reached.contains(ordinal)),
            "{ending:?}: the layer made whole keeps of its log {kept:?}, its map reaching {reached:?}"
        );
    }
    true
}

#[test]
fn a_loan_is_not_left_open_by_a_release_and_take_over() {
    a_loan_meets(Ending::Released);
}

#[test]
fn a_loan_is_not_left_open_by_a_drop() {
    a_loan_meets(Ending::Dropped);
}

#[test]
fn a_loan_open_at_a_crash_is_repaid_after_the_restart() {
    a_loan_meets(Ending::Crashed);
}

#[test]
fn a_loan_beside_a_log_kept_for_a_follower_is_repaid() {
    a_loan_meets(Ending::KeptForAFollower);
}

/// A layer whose next checkpoint slot has no place (as a layer of the build
/// before), at a pool filled to the reserve while it writes over what it
/// wrote: its checkpoint's turn, once the pool is short and the layer has
/// pushed segments its map no longer reaches past what it owes, lends the
/// checkpoint its place, and a crash as soon as it is leaves nothing open:
/// after the restart the layer pushes all it has, owes nothing, the reserve
/// is whole again, and it reads as written.
#[test]
fn a_checkpoint_lent_its_place_leaves_nothing_open_at_a_crash() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a checkpoint's loan",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let _watch = watch(
        "a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    for round in 0..3u64 {
        disk.write(0, &pattern(round + 1, (2 * MIB) as usize))
            .expect("a write");
    }
    disk.flush().expect("a flush");
    settle(&source);
    // As a layer of the build before, which took a checkpoint slot's
    // place only when it first wrote there: the next slot has none.
    // Once the first checkpoint has taken both slots' places.
    let since = Instant::now();
    while stats(&source, "v-0").checkpoint_segments < 2 {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the first checkpoint takes both slots: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(10));
    }
    // From here no checkpoint's turn runs but the ones this test runs, and
    // nothing is given back: what frees a segment would be taken by the
    // checkpoint's own ask, which must be refused for it to be lent.
    source.hold_checkpoints(true);
    source.hold_give_back(true);
    // Written over while the pool has room: a segment pushed that the map no
    // longer reaches, which the newest checkpoint still names, so it is not
    // given back, and is what repays a loan.
    let mut round = 3u64;
    loop {
        disk.write(0, &pattern(round + 1, (2 * MIB) as usize))
            .expect("a write while the pool has room");
        disk.flush().expect("a flush");
        round += 1;
        let since = Instant::now();
        while {
            let now = stats(&source, "v-0");
            now.pushed < now.end
        } {
            assert!(
                since.elapsed() < Duration::from_secs(180),
                "a write is pushed while the pool has room: {:?}",
                stats(&source, "v-0")
            );
            thread::sleep(Duration::from_millis(5));
        }
        if stats(&source, "v-0").unreached > 0 {
            break;
        }
        assert!(
            round < 20,
            "written over, a pushed segment is no longer reached: {:?}",
            stats(&source, "v-0")
        );
    }
    // Only now, the pool about to be filled: a slot given back while the push
    // is granted segments takes its place again before the log's next one.
    assert!(source.give_back_next_checkpoint_slot(&volume) > 0);
    fill_to(&place, KEPT);
    // The round the guest last wrote whole: a write cut by the crash may
    // or may not be there after it.
    let done = Arc::new(AtomicU64::new(round - 1));
    {
        let (disk, done) = (Arc::clone(&disk), Arc::clone(&done));
        thread::spawn(move || {
            for round in round..40u64 {
                if disk
                    .write(0, &pattern(round + 1, (2 * MIB) as usize))
                    .is_err()
                {
                    return;
                }
                done.store(round, Ordering::SeqCst);
            }
        });
    }
    // What a loan needs, however slow the machine: the pool short for the
    // layer, and pushed segments its map no longer reaches, which repay it,
    // past what it owes.
    let since = Instant::now();
    loop {
        let now = stats(&source, "v-0");
        if now.pool_short && now.unreached > now.owed {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the pool is short and the layer has room to repay a loan: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    // The slot's places given back may reach the pool after it was filled:
    // filled again, as nothing else frees a segment now.
    fill_to(&place, KEPT);
    // A turn takes its snapshot at the log's end and writes it once the push
    // reaches it: turns are run, none but these, until one is lent its place.
    let since = Instant::now();
    while stats(&source, "v-0").borrowed_for_checkpoints == 0 {
        assert!(
            source.checkpoint_turn(&volume),
            "the volume has its live layer"
        );
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "a checkpoint's turn at a short pool is lent its place: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(5));
    }
    let _ = source.stop();
    let written = done.load(Ordering::SeqCst);
    hand_back(&place, usize::MAX);
    let again = place.worker("worker-0");
    let disk = again.warm(&volume).expect("warm after the crash");
    settle(&again);
    let now = repaid(&again, "v-0");
    assert_eq!(now.pushed, now.end, "{now:?}");
    assert_eq!(now.owed, 0, "{now:?}");
    assert!(reserve_whole(&place), "the reserve is whole again");
    let mut read = vec![0; (2 * MIB) as usize];
    disk.read(0, &mut read).expect("a read");
    assert!(
        read == pattern(written + 1, (2 * MIB) as usize)
            || read == pattern(written + 2, (2 * MIB) as usize),
        "the disk reads as the guest last wrote it"
    );
}

/// Idle live layers beside one that writes, at a pool near the reserve:
/// they add nothing to the band, take no place in the pool, and the one
/// that writes is not held to a share of them all.
#[test]
fn idle_layers_neither_make_the_pool_short_nor_take_its_room() {
    const IDLE: usize = 200;
    let place = short_place(48);
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    for at in 0..IDLE {
        let name = format!("i{at}");
        place.record.put(
            &name,
            MIB,
            &[],
            Some(&format!("{name}-0")),
            Some("worker-0"),
        );
        source.warm(&VolumeName::from(name.as_str())).expect("warm");
    }
    settle(&source);
    let warmed: Vec<u64> = (0..IDLE)
        .map(|at| stats(&source, &format!("i{at}-0")).end)
        .collect();
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let disk = source.warm(&VolumeName::from("v")).expect("warm");
    let _watch = watch(
        "idle layers beside a writer",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    for round in 0..20u64 {
        model.write(
            &disk,
            (round % 4) * MIB,
            &pattern(round + 1, (2 * MIB) as usize),
        );
    }
    disk.flush().expect("a flush");
    settle(&source);
    // The band of a look taken once the writer has settled: a look before
    // it may still count the writer's tail.
    let settled = Instant::now();
    let band = loop {
        if let Some((_, _, band, ago)) = source.last_room()
            && ago < settled.elapsed()
        {
            break band;
        }
        assert!(
            settled.elapsed() < Duration::from_secs(10),
            "no look at the room after the writer settled: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(5));
    };
    if band > 3 {
        // Every idle layer that may have counted as writing: written to
        // since it warmed, a tail with no place, or a write waiting.
        let counted: Vec<_> = (0..IDLE)
            .map(|at| (format!("i{at}-0"), warmed[at]))
            .map(|(name, warmed)| (stats(&source, &name), name, warmed))
            .filter(|(idle, _, warmed)| {
                idle.end != *warmed || idle.unplaced > 0 || idle.room_wanted > 0
            })
            .map(|(idle, name, _)| (name, idle))
            .collect();
        panic!(
            "the band counts the writer alone: {band}; the writer: {:?}; idle layers that counted: {counted:?}",
            stats(&source, "v-0")
        );
    }
    for at in 0..IDLE {
        let idle = stats(&source, &format!("i{at}-0"));
        assert_eq!(
            idle.checkpoint_segments, 0,
            "an idle layer takes no place: {idle:?}"
        );
        assert!(!idle.short, "{idle:?}");
    }
    assert!(reserve_whole(&place));
    model.check(&disk);
}

/// A pool that counts the reads asked of it.
struct ReadsCounted {
    pool: Arc<dyn PoolIo>,
    reads: AtomicU64,
}

impl Through for ReadsCounted {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }

    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(ReadsCounted);

/// A quiet layer at the reserve, its cleaning held: segment 0 dead, but
/// pinned by the one checkpoint written (its other slot has no place);
/// segment 1 with 2 MiB read from it when `light`, else all 3; a tail of
/// one segment with no place, lent nothing; and no write waiting. The look
/// is held from the start, so the layer learns the pool is short only from
/// the place refused to the tail, and the pool is left three places above
/// its reserve: segments 0 and 1, and the first checkpoint's slot.
struct Quiet {
    place: Place,
    source: Arc<Engine>,
    disk: Arc<Disk>,
    model: Model,
    pool: Arc<ReadsCounted>,
    _watch: Watch,
}

fn quiet_layer(what: &str, light: bool) -> Quiet {
    let zeroed = match light {
        true => 4 * MIB,
        false => 3 * MIB,
    };
    quiet_layer_zeroed(what, zeroed)
}

/// As [`quiet_layer`], with the first `zeroed` bytes written over: 3 MiB is
/// segment 0 alone, and each MiB more one of segment 1's.
fn quiet_layer_zeroed(what: &str, zeroed: u64) -> Quiet {
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 8 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let pool = Arc::new(ReadsCounted {
        pool: place.base(),
        reads: AtomicU64::new(0),
    });
    let source = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let watch = watch(what, WATCHED, &place, &[(&source, "v-0")]);
    let mut model = Model::new(SIZE);
    source.hold_cleaning(true);
    source.hold_looks(true);
    fill_to(&place, KEPT + 4);
    // A MiB a write, three to a segment: segments 0 and 1, the places of
    // both checkpoint slots (held before the log's segment 1: what gives
    // room back is held first), and a checkpoint whose map reaches segment 0.
    // Then the slot written next gives its place back, as a layer the build
    // before left it: its next checkpoint needs a place it does not hold.
    model = mib_writes_within_a_minute(
        "the first two segments",
        &source,
        &disk,
        model,
        (0..6u64).map(|at| (at, at + 1)).collect(),
    );
    settle(&source);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.checkpoint > 0 {
            break;
        }
        moving.goes_on("a checkpoint that reaches segment 0", &now);
        thread::sleep(Duration::from_millis(5));
    }
    assert!(source.give_back_next_checkpoint_slot(&volume) > 0);
    fill_to(&place, KEPT);
    // With the cluster's answers held: a MiB that begins the tail, then
    // zeros over segment 0's data, and over a MiB of segment 1's when
    // `light`, which take no room in the log.
    place.record.state.lock().expect("record").grants_held = true;
    model =
        mib_writes_within_a_minute("the tail's first MiB", &source, &disk, model, vec![(6, 60)]);
    model.zero(&disk, 0, zeroed);
    disk.flush().expect("a flush");
    assert_eq!(free(&place), KEPT, "the pool is at its reserve");
    place.record.state.lock().expect("record").grants_held = false;
    source.hold_looks(false);
    // The state, before cleaning goes on: the tail's one segment lent
    // nothing, its one return kept for the checkpoint's place.
    let mut moving = Moving::traced(&source, "v-0");
    let now = loop {
        let now = stats(&source, "v-0");
        if now.unlent.is_some() {
            break now;
        }
        moving.goes_on("the tail's place refused, and nothing lent", &now);
        thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(now.unlent, Some((1, 0)), "lent nothing: {now:?}");
    assert_eq!(now.unreached, 1, "segment 0 is the one return: {now:?}");
    assert_eq!(
        now.unplaced, 1,
        "a tail of one segment with no place: {now:?}"
    );
    assert_eq!(now.room_wanted, 0, "no write waits: {now:?}");
    Quiet {
        place,
        source,
        disk,
        model,
        pool,
        _watch: watch,
    }
}

/// The quiet layer with segment 1 light: copied into the tail, segment 1
/// begins nothing and is a second return; the tail is lent its place, the
/// push passes the log's end, the checkpoint's place is lent and the
/// checkpoint written, and both are given back. The layer does so by
/// itself, with no write of the guest's waiting and no room from outside:
/// everything it wrote reaches the pool.
#[test]
fn a_quiet_layer_whose_tail_is_lent_nothing_makes_its_own_room_and_pushes_all() {
    let Quiet {
        place,
        source,
        disk,
        model,
        ..
    } = quiet_layer("a quiet layer that makes its own room", true);
    source.hold_cleaning(false);
    let quiet = {
        let mut moving = Moving::traced(&source, "v-0");
        loop {
            let now = stats(&source, "v-0");
            if now.pushed == now.end {
                break now;
            }
            assert_eq!(now.room_wanted, 0, "no write waits: {now:?}");
            moving.goes_on("the quiet layer pushing all it wrote", &now);
            thread::sleep(Duration::from_millis(20));
        }
    };
    let now = repaid(&source, "v-0");
    assert_eq!(now.pushed, now.end, "everything written is pushed: {now:?}");
    assert_eq!(now.owed, 0, "and all it borrowed given back: {now:?}");
    assert!(reserve_whole(&place), "the reserve is whole again: {now:?}");
    model.check(&disk);
    eprintln!("virtax-quiet-layer: {quiet:?}");
}

/// The quiet layer with segment 1 whole: copied into the tail it would fill
/// it and begin another, which would not repay the loan, so it cannot make
/// its own room. What fits the tail is copied, the copy that would begin a
/// segment is refused, and then nothing spins: for seconds the log's end
/// holds and nothing is read from the pool. A segment from outside lets it
/// push all it wrote.
#[test]
fn a_quiet_layer_that_cannot_make_its_own_room_holds_still_and_reads_nothing() {
    let Quiet {
        place,
        source,
        disk,
        model,
        pool,
        ..
    } = quiet_layer("a quiet layer that cannot make its own room", false);
    source.hold_cleaning(false);
    // What fits the tail's room is copied, the copy that would begin a
    // segment is refused; then the end holds. On a loaded host the copies
    // may come seconds after the cleaner chose what to empty: the end held
    // for a while does not say they were tried.
    let refused = || {
        source
            .traced(&LayerName::from("v-0"))
            .iter()
            .filter_map(|line| line.split(" copy ").nth(1))
            .filter_map(|copy| copy.split(" begins ").nth(1))
            .filter_map(|begun| begun.split(' ').next())
            .any(|begun| begun.parse::<u64>().is_ok_and(|begun| begun > 0))
    };
    let mut moving = Moving::traced(&source, "v-0");
    let mut still: Option<(u64, Instant)> = None;
    loop {
        let now = stats(&source, "v-0");
        assert!(now.pushed < now.end, "it cannot push all: {now:?}");
        match still {
            Some((end, since)) if end == now.end => {
                if since.elapsed() > Duration::from_secs(1) && refused() {
                    break;
                }
            }
            _ => still = Some((now.end, Instant::now())),
        }
        moving.goes_on("the quiet layer coming to hold still", &now);
        thread::sleep(Duration::from_millis(20));
    }
    // A pass of cleaning that would only be refused again reads nothing and
    // tries no copy: the layer's decisions about room say each copy tried.
    let copies = || {
        source
            .traced(&LayerName::from("v-0"))
            .iter()
            .filter(|line| line.contains(" copy "))
            .count()
    };
    let (end, reads, tried) = (
        stats(&source, "v-0").end,
        pool.reads.load(Ordering::SeqCst),
        copies(),
    );
    thread::sleep(Duration::from_secs(3));
    let now = stats(&source, "v-0");
    assert!(
        copies() <= tried,
        "no copy is tried again while it waits: {now:?}\n{}",
        source.traced(&LayerName::from("v-0")).join("\n")
    );
    assert_eq!(now.end, end, "the log's end holds: {now:?}");
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "nothing is read from the pool while it waits: {now:?}"
    );
    assert!(
        now.unlent.is_some_and(|(needed, returns)| needed > returns),
        "{now:?}"
    );
    // The segment the tail lacks, from outside.
    hand_back(&place, 1);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.pushed == now.end {
            break;
        }
        moving.goes_on("the layer pushing all once a segment came", &now);
        thread::sleep(Duration::from_millis(20));
    }
    model.check(&disk);
}

/// The quiet layer with segment 1 light and a MiB more of it written over
/// (1 MiB read from it), and a guest's write of 2 MiB that waits: the tail's
/// one segment has no place and is lent nothing, and the segment it ends in
/// has the write's room. Segment 1's copy would take that room, and the
/// batch (segment 1 alone) would not pay for the segment the write then
/// begins: 1 + 1 < 1 + 1 + the checkpoint's place. So the layer waits,
/// saying so, and a refused pass reads nothing: over two seconds no copy is
/// made, nothing is read from the pool and the log's end holds. One segment
/// from outside, a change, is looked at again: the write lands.
#[test]
fn a_write_whose_room_a_copy_would_take_unpaid_waits_saying_so_and_reads_nothing() {
    let Quiet {
        place,
        source,
        disk,
        mut model,
        pool,
        ..
    } = quiet_layer_zeroed("a write whose room a copy would take unpaid", 5 * MIB);
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, 0, &pattern(90, (2 * MIB) as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 {
            break;
        }
        assert!(!writing.is_finished(), "the write waits: {now:?}");
        moving.goes_on("the write coming to wait", &now);
        thread::sleep(Duration::from_millis(5));
    }
    source.hold_cleaning(false);
    let volume = VolumeName::from("v");
    let refused = |source: &Engine| {
        source
            .traced(&LayerName::from("v-0"))
            .iter()
            .any(|line| line.contains("copy refused"))
    };
    let mut moving = Moving::traced(&source, "v-0");
    let waits = loop {
        let now = stats(&source, "v-0");
        if refused(&source)
            && source
                .waiting_volumes(Duration::from_secs(1))
                .contains(&volume)
        {
            break now;
        }
        assert!(!writing.is_finished(), "the write waits: {now:?}");
        moving.goes_on("the copy refused, and the volume said waiting", &now);
        thread::sleep(Duration::from_millis(20));
    };
    assert!(settled_or_said(&waits) || waits.unreached > 0, "{waits:?}");
    let copies = |source: &Engine| {
        source
            .traced(&LayerName::from("v-0"))
            .iter()
            .filter(|line| line.contains(" copy "))
            .count()
    };
    let (copied, reads, end) = (
        copies(&source),
        pool.reads.load(Ordering::SeqCst),
        stats(&source, "v-0").end,
    );
    thread::sleep(Duration::from_secs(2));
    let now = stats(&source, "v-0");
    assert_eq!(
        copies(&source),
        copied,
        "no copy is made while it waits: {now:?}"
    );
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "nothing is read from the pool while it waits: {now:?}"
    );
    assert_eq!(now.end, end, "the log's end holds: {now:?}");
    assert!(!writing.is_finished(), "the write still waits: {now:?}");
    hand_back(&place, 1);
    let mut moving = Moving::traced(&source, "v-0");
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        moving.goes_on("the write, once a segment came", &now);
        thread::sleep(Duration::from_millis(20));
    }
    let model = writing.join().expect("the write");
    model.check(&disk);
}

const PIECE: u64 = 256 << 10;

/// A state at the reserve for a write that waits, built with cleaning and
/// the look held, from two victims of `victims` pieces of 256 KiB each, read,
/// and an end segment of `end` pieces. When `placed`: the victims are
/// segments 0 and 2, segment 1 is written full and then over, given back
/// once checkpointed and taken by another layer, and segment 3, which the
/// log ends in, has a place: the tail's loan whole. Else the victims are
/// segments 0 and 1 and segment 2, which the log ends in, has no place and
/// no return to be lent on. Then a guest's write of `write` bytes waits.
struct Walled {
    place: Place,
    source: Arc<Engine>,
    disk: Arc<Disk>,
    writing: thread::JoinHandle<Model>,
    _watch: Watch,
}

fn walled(what: &str, victims: [u64; 2], end: u64, placed: bool, write: u64) -> Walled {
    walled_slots(what, victims, end, placed, write, 2)
}

/// As [`walled`], with `slots` of the checkpoints' two slots given a place:
/// with one, the next checkpoint's place is one more the tail's loan must
/// leave a return for (no place for the end segment only).
fn walled_slots(
    what: &str,
    victims: [u64; 2],
    end: u64,
    placed: bool,
    write: u64,
    slots: usize,
) -> Walled {
    let Unwritten {
        place,
        source,
        disk,
        mut model,
        at,
        watch,
    } = unwritten_slots(what, victims, end, placed, slots);
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, at + 8 * MIB, &pattern(900, write as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 || writing.is_finished() {
            break;
        }
        moving.goes_on("the write coming to wait", &now);
        thread::sleep(Duration::from_millis(5));
    }
    Walled {
        place,
        source,
        disk,
        writing,
        _watch: watch,
    }
}

/// A walled state before its write: what the guest wrote, and where the
/// next of its writes goes past.
struct Unwritten {
    place: Place,
    source: Arc<Engine>,
    disk: Arc<Disk>,
    model: Model,
    at: u64,
    watch: Watch,
}

fn unwritten(what: &str, victims: [u64; 2], end: u64, placed: bool) -> Unwritten {
    unwritten_slots(what, victims, end, placed, 2)
}

fn unwritten_slots(
    what: &str,
    victims: [u64; 2],
    end: u64,
    placed: bool,
    slots: usize,
) -> Unwritten {
    assert!(
        slots == 2 || !placed,
        "one slot only with no place for the end segment"
    );
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let watch = watch(what, WATCHED, &place, &[(&source, "v-0")]);
    let mut model = Model::new(SIZE);
    source.hold_cleaning(true);
    source.hold_looks(true);
    // The segments the layer holds, and both checkpoints' slots: what gives
    // room back is held before the log's segment 1.
    fill_to(&place, KEPT + 2 + if placed { 4 } else { 2 });
    // Each piece at an offset of its own: what is read is what was written.
    let mut at = 0u64;
    let piece = |model: &mut Model, at: &mut u64, count: u64, seed: u64| {
        for index in 0..count {
            model.write(&disk, *at, &pattern(seed + index, PIECE as usize));
            *at += PIECE;
        }
        disk.flush().expect("a flush");
    };
    // Fifteen pieces to a segment, each segment written whole: a victim's
    // pieces past its own are written over later, which leaves it read as
    // much as it is.
    let first = at;
    piece(&mut model, &mut at, 15, 1);
    let dead = at;
    if placed {
        piece(&mut model, &mut at, 15, 100);
    }
    let second = at;
    piece(&mut model, &mut at, 15, 200);
    let lightened = |model: &mut Model| {
        for (from, count) in [(first, victims[0]), (second, victims[1])] {
            if count < 15 {
                model.zero(&disk, from + count * PIECE, (15 - count) * PIECE);
            }
        }
        disk.flush().expect("a flush");
    };
    if placed {
        piece(&mut model, &mut at, end, 300);
    }
    settle(&source);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("the checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
    // One slot only: the slot written next gives its place back, as a layer
    // the build before left it.
    if slots == 1 {
        assert!(source.give_back_next_checkpoint_slot(&volume) > 0);
        fill_to(&place, KEPT);
    }
    if placed {
        source.hold_looks(false);
        let mut moving = Moving::traced(&source, "v-0");
        while !stats(&source, "v-0").pool_short {
            moving.goes_on("a look that says the pool short", &stats(&source, "v-0"));
            thread::sleep(Duration::from_millis(5));
        }
        // Segment 1 written over: given back once checkpointed (at once, the
        // pool short), and taken by another layer.
        model.zero(&disk, dead, 15 * PIECE);
        lightened(&mut model);
        let mut moving = Moving::traced(&source, "v-0");
        loop {
            let now = stats(&source, "v-0");
            if now.given_back.contains(&1) && now.pushed == now.end {
                break;
            }
            moving.goes_on("segment 1 given back", &now);
            thread::sleep(Duration::from_millis(5));
        }
        fill_to(&place, KEPT);
    } else {
        // The end segment's pieces with the cluster's answers held, the look
        // still held: it begins a segment that has no place, and none is
        // granted once they are let go, nor lent: no return.
        place.record.state.lock().expect("record").grants_held = true;
        model = mib_pieces_within_a_minute(&source, &disk, model, at, end);
        at += end * PIECE;
        lightened(&mut model);
        assert_eq!(free(&place), KEPT, "the pool is at its reserve");
        place.record.state.lock().expect("record").grants_held = false;
        source.hold_looks(false);
        let mut moving = Moving::traced(&source, "v-0");
        loop {
            let now = stats(&source, "v-0");
            if now.pool_short && now.unlent.is_some() {
                break;
            }
            moving.goes_on("the tail lent nothing, the pool short", &now);
            thread::sleep(Duration::from_millis(5));
        }
    }
    Unwritten {
        place,
        source,
        disk,
        model,
        at,
        watch,
    }
}

/// Writes `count` pieces from `at` on a thread of its own: the model, or a
/// failure when they do not end within a minute.
fn mib_pieces_within_a_minute(
    engine: &Arc<Engine>,
    disk: &Arc<Disk>,
    mut model: Model,
    at: u64,
    count: u64,
) -> Model {
    let (sender, receiver) = std::sync::mpsc::channel();
    let disk = Arc::clone(disk);
    thread::spawn(move || {
        for index in 0..count {
            model.write(
                &disk,
                at + index * PIECE,
                &pattern(300 + index, PIECE as usize),
            );
        }
        disk.flush().expect("a flush");
        let _ = sender.send(model);
    });
    receiver
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| {
            panic!(
                "the end segment's pieces did not end within a minute: {:?}\nits last decisions about room:\n{}",
                stats(engine, "v-0"),
                engine.traced(&LayerName::from("v-0")).join("\n")
            )
        })
}

/// How a walled state ended: the write landed, or the layer waits and
/// says so; and whether the rule for the write's room refused a copy.
#[derive(Debug, PartialEq, Eq)]
enum Ended {
    Written { refused: bool },
    Waits { refused: bool },
}

/// Lets cleaning go on in a walled state and runs it to its end: the write
/// lands, or the layer waits and says so, its log's end still for two
/// seconds. Throughout, the log's end never passes where it stood plus the
/// write's need and two segments; no segment is a victim twice, the guest
/// writing nothing more than the one write (so neither within one making of
/// room, which a guest's write re-bases); and over the whole run the cleaner copies at most three times the
/// live bytes the layer held at the start and the write, whatever shape a
/// spin takes. Then, if it waits, a segment
/// from outside at a time until the write lands: a refused state is looked
/// at again when room comes. Answers how it ended first.
fn run_to_its_end(state: Walled, write: u64, what: &str) -> Ended {
    let Walled {
        place,
        source,
        disk,
        writing,
        ..
    } = state;
    let at_start = stats(&source, "v-0");
    let start = at_start.end;
    let bound = start + write + 2 * MIB + 2 * SEGMENT;
    let live_at_start: u64 = at_start.live.values().sum();
    let copy_bound = 3 * (live_at_start + write);
    let volume = VolumeName::from("v");
    source.hold_cleaning(false);
    let check = |now: &virtax_storage::engine::LogStats| {
        let traced = source.traced(&LayerName::from("v-0"));
        assert!(
            now.end <= bound,
            "{what}: the log's end passes its start {start} plus the write's need and two segments: {now:?}\n{}",
            traced.join("\n")
        );
        let copied = now.copied - at_start.copied;
        assert!(
            copied <= copy_bound,
            "{what}: the cleaner copied {copied} bytes, over three times the {live_at_start} live at the start and the write's {write}: {copy_bound}\n{}",
            traced.join("\n")
        );
        let mut chosen: Vec<u32> = traced
            .iter()
            .filter_map(|line| line.split(" victim ").nth(1))
            .filter_map(|victim| victim.split(' ').next())
            .filter_map(|victim| victim.parse().ok())
            .collect();
        chosen.dedup();
        let mut seen = std::collections::BTreeSet::new();
        for victim in &chosen {
            assert!(
                seen.insert(*victim),
                "{what}: segment {victim} is a victim twice in the run, the guest writing nothing more: {chosen:?}\n{}",
                traced.join("\n")
            );
        }
        let mut making: Vec<u32> = Vec::new();
        for line in &traced {
            // A re-based making is one anew: it may take what the guest wrote.
            if line.contains("making of room re-based") {
                making.clear();
                continue;
            }
            let Some(chosen) = line.split(" victim ").nth(1) else {
                continue;
            };
            let mut words = chosen.split(' ');
            let Some(victim) = words.next().and_then(|victim| victim.parse::<u32>().ok()) else {
                continue;
            };
            match chosen.contains("for_room true") {
                true if making.last() == Some(&victim) => {}
                true => {
                    assert!(
                        !making.contains(&victim),
                        "{what}: segment {victim} is a victim twice in one making of room: {making:?}\n{}",
                        traced.join("\n")
                    );
                    making.push(victim);
                }
                false => making.clear(),
            }
        }
    };
    let began = Instant::now();
    let mut still: Option<(u64, Instant)> = None;
    let refused = || {
        source
            .traced(&LayerName::from("v-0"))
            .iter()
            .any(|line| line.contains("copy refused"))
    };
    let ended = loop {
        let now = stats(&source, "v-0");
        check(&now);
        if writing.is_finished() {
            break Ended::Written { refused: refused() };
        }
        let said = source
            .waiting_volumes(Duration::from_secs(1))
            .contains(&volume)
            && settled_or_said(&now);
        match still {
            Some((end, since)) if end == now.end => {
                if said && since.elapsed() >= Duration::from_secs(2) {
                    break Ended::Waits { refused: refused() };
                }
            }
            _ => still = Some((now.end, Instant::now())),
        }
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "{what}: neither does the write land nor does the layer say it waits: {now:?}\n{}",
            source.traced(&LayerName::from("v-0")).join("\n")
        );
        thread::sleep(Duration::from_millis(20));
    };
    let began = Instant::now();
    while !writing.is_finished() {
        hand_back(&place, 1);
        place.record.state.lock().expect("record").kept = 0;
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "{what}: the write does not land once room came: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(100));
    }
    let model = writing.join().expect("the write");
    model.check(&disk);
    ended
}

/// The spin's state: two victims of a whole segment's worth (3.75 MiB, as
/// written in steps), the tail's loan whole, the end segment with 8 pieces,
/// and a write whose need is just over the room left. The first victim's
/// copy fills the end segment, begins the next and runs on into the write's
/// room there; its last step would leave less than the write needs, and the
/// batch it is (one victim) pays only for the segment it empties, not for
/// the write's spill: refused. The layer waits, saying so, the log's end
/// within its start plus the write and two segments, and nothing is copied
/// twice; a segment from outside lets the write land. Before the rule, the
/// next victim followed, and the next, the log walking a segment a cycle.
#[test]
fn a_victims_copy_that_would_leave_a_waiting_write_short_of_its_room_stops_and_nothing_cycles() {
    const WRITE: u64 = 2 * MIB + 128 * 1024;
    let state = walled("the spin's state", [15, 15], 8, true, WRITE);
    assert_eq!(
        run_to_its_end(state, WRITE, "the spin's state"),
        Ended::Waits { refused: true },
        "the copy is refused, and the write waits for room from outside"
    );
}

/// Two writes wait, a large one and then a small one: the room the rule
/// guards for them is the large one's, not the last one's.
#[test]
fn of_two_writes_that_wait_the_room_guarded_is_the_larger_ones() {
    let Quiet {
        place: _place,
        source,
        disk,
        ..
    } = quiet_layer("two writes that wait", true);
    const LARGE: u64 = 2 * MIB + 128 * 1024;
    const SMALL: u64 = 512 * 1024;
    let write = |at: u64, len: u64, seed: u64| {
        let disk = Arc::clone(&disk);
        let mut model = Model::new(8 * MIB);
        thread::spawn(move || {
            model.write(&disk, at, &pattern(seed, len as usize));
            disk.flush().expect("a flush");
        })
    };
    let _large = write(0, LARGE, 91);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 {
            break;
        }
        moving.goes_on("the large write coming to wait", &now);
        thread::sleep(Duration::from_millis(5));
    }
    let needed = stats(&source, "v-0").room_needed;
    assert!(needed > LARGE, "the large write's need: {needed}");
    let _small = write(6 * MIB, SMALL, 92);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let traced = source.traced(&LayerName::from("v-0"));
        if traced
            .iter()
            .filter(|line| line.contains("guest waits through"))
            .count()
            >= 2
        {
            break;
        }
        moving.goes_on("the small write coming to wait", &stats(&source, "v-0"));
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        stats(&source, "v-0").room_needed,
        needed,
        "the room guarded is the larger write's"
    );
}

/// Two writes wait behind a tail lent nothing; one segment from outside is
/// granted for them, and one lands in it, filling it: the other waits again,
/// for the next segment. The room guarded is then at least its need, not
/// nothing. Then it runs to its end: it lands, or the
/// layer waits and says so, the log's end within its start plus the write
/// and two segments, nothing copied twice.
#[test]
fn a_write_that_waits_again_after_a_grant_has_its_room_guarded_again() {
    let Quiet {
        place,
        source,
        disk,
        ..
    } = quiet_layer("a write that waits again after a grant", true);
    const FIRST: u64 = 2 * MIB;
    const SECOND: u64 = 3 * MIB / 2;
    let write = |at: u64, len: u64, seed: u64| {
        let disk = Arc::clone(&disk);
        let mut model = Model::new(8 * MIB);
        thread::spawn(move || {
            model.write(&disk, at, &pattern(seed, len as usize));
            disk.flush().expect("a flush");
        })
    };
    let start = stats(&source, "v-0").end;
    let first = write(0, FIRST, 93);
    let second = write(5 * MIB, SECOND, 94);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let traced = source.traced(&LayerName::from("v-0"));
        if traced
            .iter()
            .filter(|line| line.contains("guest waits through"))
            .count()
            >= 2
        {
            break;
        }
        moving.goes_on("both writes coming to wait", &stats(&source, "v-0"));
        thread::sleep(Duration::from_millis(5));
    }
    let begun = stats(&source, "v-0").guest_begun_while_short;
    let granted_before = source
        .traced(&LayerName::from("v-0"))
        .iter()
        .filter(|line| line.contains("the push is granted segment"))
        .count();
    hand_back(&place, 1);
    // Who has the segment: the waiting writes (one lands, the other waits
    // again), or the push, for the tail's place (both wait on: the pool is
    // at its reserve again). Both landing would be writes let go on with no
    // room; the rule then still bounds the log and the layer says it waits.
    enum Then {
        OneWaitsAgain { landed: u64, waits: u64 },
        PushTookIt,
        BothLanded,
    }
    let mut moving = Moving::traced(&source, "v-0");
    let then = loop {
        let now = stats(&source, "v-0");
        if first.is_finished() && second.is_finished() {
            break Then::BothLanded;
        }
        if now.room_wanted != 0 && (first.is_finished() || second.is_finished()) {
            break match first.is_finished() {
                true => Then::OneWaitsAgain {
                    landed: FIRST,
                    waits: SECOND,
                },
                false => Then::OneWaitsAgain {
                    landed: SECOND,
                    waits: FIRST,
                },
            };
        }
        let push_took_it = now.unplaced == 0
            && source
                .traced(&LayerName::from("v-0"))
                .iter()
                .filter(|line| line.contains("the push is granted segment"))
                .count()
                > granted_before;
        if push_took_it && now.room_wanted != 0 {
            break Then::PushTookIt;
        }
        moving.goes_on("the segment going to the writes or to the push", &now);
        thread::sleep(Duration::from_millis(5));
    };
    let now = stats(&source, "v-0");
    eprintln!(
        "short-pool ending: {}",
        match then {
            Then::OneWaitsAgain { .. } => "one write waits again",
            Then::PushTookIt => "the push took the segment",
            Then::BothLanded => "both landed",
        }
    );
    match then {
        // At least its need: the largest need of the writes that waited
        // stays until the last wait ends.
        Then::OneWaitsAgain { landed, waits } => assert!(
            now.room_needed >= waits + 2 * 4096,
            "the write that waits again ({waits} bytes, after one of {landed} landed) has its room guarded: {now:?}"
        ),
        Then::PushTookIt => assert!(
            now.short && now.room_needed >= FIRST.max(SECOND),
            "the pool is short still, and the writes' room guarded: {now:?}"
        ),
        Then::BothLanded => {
            // Both may land only in room they were granted: neither begins
            // a segment with no place while the pool is short.
            assert_eq!(
                now.guest_begun_while_short, begun,
                "both writes landed, neither beginning a segment with no place: {now:?}"
            );
            assert!(
                now.end <= start + FIRST + SECOND + 2 * SEGMENT,
                "the log's end within its start, the writes and two segments: {now:?}"
            );
            let saying = Instant::now();
            while !source
                .waiting_volumes(Duration::from_secs(1))
                .contains(&VolumeName::from("v"))
            {
                assert!(
                    saying.elapsed() < Duration::from_secs(180),
                    "the layer waits for room for its tail and says so: {:?}",
                    stats(&source, "v-0")
                );
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
    source.hold_cleaning(false);
    let began = Instant::now();
    while !(first.is_finished() && second.is_finished()) {
        let now = stats(&source, "v-0");
        let said = source
            .waiting_volumes(Duration::from_secs(1))
            .contains(&VolumeName::from("v"));
        if said && began.elapsed() > Duration::from_secs(5) {
            hand_back(&place, 1);
        }
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "the write that waited again lands, or the layer says it waits: {now:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Two writes wait behind a tail lent nothing, their own asks for room held,
/// the layer's next checkpoint slot with no place (as a layer the build
/// before left it). Of the two segments that come back from outside, the
/// first goes to that slot (what gives room back is held first), the second
/// to the push, for the tail's place. The pool is at its reserve again: it is short still; a
/// write may land in the room the tail's segment has, and none begins a
/// segment with no place. Room once their asks go on, and both land.
#[test]
fn a_segment_the_push_takes_at_the_reserve_leaves_the_pool_short_and_the_writes_waiting() {
    let Quiet {
        place,
        source,
        disk,
        ..
    } = quiet_layer("a segment the push takes at the reserve", true);
    const FIRST: u64 = 2 * MIB;
    const SECOND: u64 = 3 * MIB / 2;
    let write = |at: u64, len: u64, seed: u64| {
        let disk = Arc::clone(&disk);
        let mut model = Model::new(8 * MIB);
        thread::spawn(move || {
            model.write(&disk, at, &pattern(seed, len as usize));
            disk.flush().expect("a flush");
        })
    };
    let first = write(0, FIRST, 95);
    let second = write(5 * MIB, SECOND, 96);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let traced = source.traced(&LayerName::from("v-0"));
        if traced
            .iter()
            .filter(|line| line.contains("guest waits through"))
            .count()
            >= 2
        {
            break;
        }
        moving.goes_on("both writes coming to wait", &stats(&source, "v-0"));
        thread::sleep(Duration::from_millis(5));
    }
    let begun = stats(&source, "v-0").guest_begun_while_short;
    // No look at the worker's room meanwhile, as when one is late: only the
    // layer's own word that the pool is short holds the writes back.
    source.hold_looks(true);
    source.hold_room_asks(true);
    let given_before = stats(&source, "v-0").given_back.len();
    hand_back(&place, 2);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.unplaced == 0 || first.is_finished() || second.is_finished() {
            break;
        }
        moving.goes_on("the push granted the tail's place", &now);
        thread::sleep(Duration::from_millis(5));
    }
    // A while for the writes to look again: a write let go on would begin
    // a segment with no place within it.
    let watching = Instant::now();
    while watching.elapsed() < Duration::from_secs(2) {
        let now = stats(&source, "v-0");
        if now.unplaced > 0 || (first.is_finished() && second.is_finished()) {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    let now = stats(&source, "v-0");
    // At its reserve again, but for what the layer then gave back by itself:
    // its checkpoint, holding its place, frees what its map no longer reaches.
    let given = now.given_back.len() - given_before;
    assert_eq!(
        free(&place),
        KEPT + given,
        "the pool is at its reserve again, but for {given} given back: {now:?}"
    );
    // The grant itself left the pool short: the layer's own decision, before
    // any later refusal says so again.
    let traced = source.traced(&LayerName::from("v-0"));
    assert!(
        traced
            .iter()
            .any(|line| line.contains("takes its place before segment")),
        "the first segment back goes to the checkpoint slot with no place: {traced:?}"
    );
    let granted: Vec<&String> = traced
        .iter()
        .filter(|line| line.contains("the push is granted segment"))
        .collect();
    assert!(
        granted
            .last()
            .is_some_and(|line| line.ends_with("the pool is short still: true")),
        "the push's grant at the reserve leaves the pool short: {granted:?}"
    );
    assert!(now.short, "the pool is short still: {now:?}");
    // One may land in the room the tail's segment has now; none begins a
    // segment with no place, so one waits on.
    assert!(
        !(first.is_finished() && second.is_finished()),
        "a write waits on: {now:?}"
    );
    assert_ne!(now.room_wanted, 0, "it waits for room: {now:?}");
    assert_eq!(
        now.unplaced, 0,
        "no segment is begun with no place: {now:?}"
    );
    assert_eq!(
        now.guest_begun_while_short, begun,
        "nothing begun with no place while short: {now:?}"
    );
    source.hold_looks(false);
    source.hold_room_asks(false);
    hand_back(&place, 3);
    let began = Instant::now();
    while !(first.is_finished() && second.is_finished()) {
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "both writes land once room comes back: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// The cleaner's usual victim: what it reads lies in many small runs. Two
/// victims of 256 runs of 4 KiB each (1 MiB read), the end segment with no
/// place and about 0.9 MiB left, a write of 512 KiB waiting: both victims
/// fit in the end segment's room and a segment beside the write, as their
/// steps carry them, and pay for its place and the segment they begin: the
/// write is written without room from outside.
#[test]
fn a_waiting_write_behind_victims_of_many_small_runs_is_written() {
    const SMALL: u64 = 4096;
    const WRITE: u64 = 512 * 1024;
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "victims of many small runs",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(SIZE);
    source.hold_cleaning(true);
    source.hold_looks(true);
    fill_to(&place, KEPT + 4);
    // Each victim's segment: 256 runs of 4 KiB that stay read; then pieces
    // of 256 KiB, written over later, until one begins the next segment:
    // victim 1's segment begins with victim 0's last such piece, and the end
    // segment with victim 1's, written with the cluster's answers held so
    // that it has no place.
    let mut dead = Vec::new();
    let mut fillers = 12 * MIB;
    let runs = |model: &mut Model, victim: u64| {
        for run in 0..256u64 {
            model.write(
                &disk,
                victim * 2 * MIB + run * SMALL,
                &pattern(1000 * victim + run, SMALL as usize),
            );
            disk.flush().expect("a flush");
        }
    };
    let cross = |model: &mut Model, fillers: &mut u64| {
        let segment = stats(&source, "v-0").end / SEGMENT;
        let from = *fillers;
        while stats(&source, "v-0").end / SEGMENT == segment {
            model.write(
                &disk,
                *fillers,
                &pattern(500 + *fillers / PIECE, PIECE as usize),
            );
            disk.flush().expect("a flush");
            *fillers += PIECE;
        }
        (from, *fillers - from)
    };
    runs(&mut model, 0);
    dead.push(cross(&mut model, &mut fillers));
    runs(&mut model, 1);
    settle(&source);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("the checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
    place.record.state.lock().expect("record").grants_held = true;
    dead.push(cross(&mut model, &mut fillers));
    // The end segment, eleven pieces more, and the fillers written over: it
    // has no place, and nothing to lend it on.
    model = mib_pieces_within_a_minute(&source, &disk, model, 20 * MIB, 11);
    for (at, len) in dead {
        model.zero(&disk, at, len);
    }
    disk.flush().expect("a flush");
    let held = stats(&source, "v-0");
    assert_eq!(
        held.live.keys().copied().collect::<Vec<_>>(),
        vec![0, 1, 2],
        "each victim fills a segment of its own, the end segment the next: {held:?}"
    );
    assert_eq!(free(&place), KEPT, "the pool is at its reserve");
    place.record.state.lock().expect("record").grants_held = false;
    source.hold_looks(false);
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.pool_short && now.unlent.is_some() {
            break;
        }
        moving.goes_on("the tail lent nothing, the pool short", &now);
        thread::sleep(Duration::from_millis(5));
    }
    let now = stats(&source, "v-0");
    assert_eq!(
        now.live.get(&0),
        Some(&MIB),
        "victim 0 reads 1 MiB: {now:?}"
    );
    assert_eq!(
        now.live.get(&1),
        Some(&MIB),
        "victim 1 reads 1 MiB: {now:?}"
    );
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, 24 * MIB, &pattern(900, WRITE as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 || writing.is_finished() {
            break;
        }
        moving.goes_on("the write coming to wait", &now);
        thread::sleep(Duration::from_millis(5));
    }
    let state = Walled {
        place,
        source,
        disk,
        writing,
        _watch,
    };
    let what = "victims of 256 runs of 4 KiB, end 11, no place, 512 KiB";
    let got = run_to_its_end(state, WRITE, what);
    assert!(
        matches!(got, Ended::Written { .. }),
        "{what}: written without room from outside: {got:?}"
    );
}

/// A walled state: its victims, its end segment's pieces, whether that has a
/// place, its write, and whether it ends written, where that can be told.
type Row = ([u64; 2], u64, bool, u64, Option<bool>);

/// How a walled state ends, where it can be told from the state alone.
/// A write that fits the end segment's room: written at once when the end
/// segment has a place. When it has none, the tail lacks that one place and
/// has no return, and the rule's count, made at the start (it holds as the
/// batch runs), tells it: the victims read least first that fit in the end
/// segment's room and one segment more beside the write are the batch, and
/// the write is written, by the layer alone, exactly when some first of
/// them pays for itself:
///   0 returns + emptied ≥ 1 place + begun (the batch and the write
///   overrun the end segment) + no checkpoint place lacking,
/// each victim of it one the cleaner chooses (read less than a segment less
/// the write's need); else it waits. A write that spills from
/// a placed end segment: told by the run.
fn expected(victims: [u64; 2], end: u64, placed: bool, write: u64) -> Option<bool> {
    expected_lacking(victims, end, placed, write, 0)
}

/// As [`expected`], with `lacking` checkpoint places the loan must leave a
/// return for.
fn expected_lacking(
    victims: [u64; 2],
    end: u64,
    placed: bool,
    write: u64,
    lacking: u64,
) -> Option<bool> {
    const STEP: u64 = PIECE + 2 * 4096;
    // Each write of zeros that lightens a victim (and, placed, the one over
    // segment 1) takes a batch's headers in the end segment.
    let zeros = victims.iter().filter(|pieces| **pieces < 15).count() as u64 + u64::from(placed);
    let left = SEGMENT - 4096 - end * STEP - zeros * 2 * 4096;
    let need = write + 2 * 4096;
    if need > left {
        return None;
    }
    if placed {
        return Some(true);
    }
    let most = SEGMENT - need;
    let room = left + SEGMENT - need - 4096;
    let mut sorted = victims;
    sorted.sort_unstable();
    // The least victims first: the first batch that pays for itself is the
    // one the layer ends with. One that takes the write's room is allowed by
    // the rule's count too, which counts at least as many victims.
    let (mut batch, mut emptied) = (0u64, 0u64);
    for pieces in sorted {
        if batch + pieces * STEP > room || pieces * PIECE >= most {
            break;
        }
        batch += pieces * STEP;
        emptied += 1;
        if emptied > u64::from(batch + need > left) + lacking {
            return Some(true);
        }
    }
    Some(false)
}

/// Small states at the reserve, each run to its end: victims light or
/// heavy, the end segment's room more or less, with a place or none, a
/// write that fits it or spills, and the boundaries of the rule's count.
/// In every one the write lands or the layer waits and says so; the log's
/// end never passes its start plus the write and two segments; nothing is
/// copied twice; room from outside lets a write that waited land. Where the
/// end can be told from the state, it is that end: written without room
/// from outside where the loan can be made whole; waiting only where it
/// cannot.
#[test]
fn every_small_state_at_the_reserve_ends_as_its_count_says_and_nothing_cycles() {
    const SMALL: u64 = 512 * 1024;
    const LARGE: u64 = 2 * MIB + 128 * 1024;
    let mut rows: Vec<Row> = Vec::new();
    for victims in [[15, 15], [4, 15], [2, 4]] {
        for end in [4, 8, 12] {
            for placed in [true, false] {
                for write in [SMALL, LARGE] {
                    rows.push((
                        victims,
                        end,
                        placed,
                        write,
                        expected(victims, end, placed, write),
                    ));
                }
            }
        }
    }
    // The reader's rows: a victim of seven that fits; and one that cannot pay
    // for the end segment's place.
    rows.push(([7, 7], 8, true, LARGE, Some(true)));
    rows.push(([7, 15], 12, false, SMALL, Some(false)));
    // The count's boundary, the end segment with 12 pieces: two victims of
    // 17 pieces in all fit in its room and a segment beside the write, and
    // pay for its place and the segment they begin; 18 do not.
    for victims in [[8, 8], [8, 9], [9, 9], [1, 15], [2, 2]] {
        rows.push((
            victims,
            12,
            false,
            SMALL,
            expected(victims, 12, false, SMALL),
        ));
    }
    let mut ended = Vec::new();
    // The first victim, of eight pieces, crosses into a segment of its own,
    // and the write lands there without room from outside; whether the
    // second's copy into its room is refused first is the guest's race with
    // the cleaner: the reader's row.
    let what = "victims [8, 7], end 8, placed true, crossing";
    let state = walled(what, [8, 7], 8, true, LARGE);
    let got = run_to_its_end(state, LARGE, what);
    assert!(
        matches!(got, Ended::Written { .. }),
        "{what}: written without room from outside: {got:?}"
    );
    ended.push((what.to_owned(), None, got));
    for (victims, end, placed, write, expect) in rows {
        let what = format!("victims {victims:?}, end {end}, placed {placed}, write {write}");
        let state = walled(&what, victims, end, placed, write);
        let got = run_to_its_end(state, write, &what);
        match expect {
            Some(true) => assert!(
                matches!(got, Ended::Written { .. }),
                "{what}: written without room from outside: {got:?}"
            ),
            Some(false) => assert!(
                matches!(got, Ended::Waits { .. }),
                "{what}: waits, the loan not to be made whole: {got:?}"
            ),
            None => {}
        }
        ended.push((what, expect, got));
    }
    let told = ended
        .iter()
        .filter(|(_, expect, _)| expect.is_some())
        .count();
    let refused = ended
        .iter()
        .filter(|(_, _, got)| {
            matches!(
                got,
                Ended::Written { refused: true } | Ended::Waits { refused: true }
            )
        })
        .count();
    assert!(refused > 0, "some states reach the rule: {ended:#?}");
    eprintln!(
        "virtax-small-states: {} states, {told} told from the state, {refused} refused a copy: {ended:?}",
        ended.len()
    );
}

/// Two writes wait behind a tail lent nothing; one segment from outside
/// lets one land. While the other has not gone on, every look at the layer
/// says a write waits, and for how much: one landing never hides the other.
#[test]
fn while_any_write_waits_the_layer_says_so_at_every_look() {
    // Five times: the moment one lands is short.
    for _ in 0..5 {
        one_landing_never_hides_the_other();
    }
}

fn one_landing_never_hides_the_other() {
    let Quiet {
        place,
        source,
        disk,
        ..
    } = quiet_layer("two writes, one landing", true);
    let write = |at: u64, len: u64, seed: u64| {
        let disk = Arc::clone(&disk);
        let mut model = Model::new(8 * MIB);
        thread::spawn(move || {
            model.write(&disk, at, &pattern(seed, len as usize));
            disk.flush().expect("a flush");
        })
    };
    let first = write(0, 2 * MIB, 95);
    let second = write(5 * MIB, 3 * MIB / 2, 96);
    let gone_on = |source: &Engine| {
        source
            .traced(&LayerName::from("v-0"))
            .iter()
            .filter(|line| line.contains("guest goes on"))
            .count()
    };
    let mut moving = Moving::traced(&source, "v-0");
    while source
        .traced(&LayerName::from("v-0"))
        .iter()
        .filter(|line| line.contains("guest waits through"))
        .count()
        < 2
    {
        moving.goes_on("both writes coming to wait", &stats(&source, "v-0"));
        thread::sleep(Duration::from_millis(5));
    }
    hand_back(&place, 1);
    let began = Instant::now();
    let mut looked = 0u64;
    while !(first.is_finished() && second.is_finished()) {
        let before = gone_on(&source);
        let now = stats(&source, "v-0");
        let after = gone_on(&source);
        if before == after && after < 2 {
            assert!(
                now.room_wanted != 0 && now.room_needed != 0,
                "a write waits, and the layer says so: {now:?}"
            );
            looked += 1;
        }
        if began.elapsed() > Duration::from_secs(5) {
            hand_back(&place, 1);
        }
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "the writes land: {now:?}"
        );
    }
    assert!(looked > 0, "looked at while a write waited");
}

/// The state of the load's failure: victims of 4 and 15 pieces, the end
/// segment of 8 with no place, a write of 512 KiB. The write lands after the
/// first victim's copy; no copy goes on for it after it has gone on (a
/// step already under way at most), and no victim is chosen for room once
/// no write waits: nothing is copied for nobody.
#[test]
fn once_the_write_it_was_for_lands_no_copy_goes_on() {
    const SMALL: u64 = 512 * 1024;
    let what = "victims [4, 15], end 8, no place, a write landing";
    let Walled {
        place: _place,
        source,
        writing,
        ..
    } = walled(what, [4, 15], 8, false, SMALL);
    source.hold_cleaning(false);
    let began = Instant::now();
    while !writing.is_finished() {
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "{what}: the write lands: {:?}\nits last decisions about room:\n{}",
            stats(&source, "v-0"),
            source.traced(&LayerName::from("v-0")).join("\n")
        );
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_secs(2));
    let traced = source.traced(&LayerName::from("v-0"));
    let landed = traced
        .iter()
        .position(|line| line.contains("guest goes on"))
        .unwrap_or_else(|| {
            panic!(
                "{what}: the write is traced going on:\n{}",
                traced.join("\n")
            )
        });
    let after = &traced[landed + 1..];
    assert!(
        after.iter().filter(|line| line.contains(" copy ")).count() <= 1,
        "{what}: a step under way at most once the write went on:\n{}",
        traced.join("\n")
    );
    assert!(
        !after
            .iter()
            .any(|line| line.contains(" victim ") && line.contains("for_room true")),
        "{what}: no victim chosen for room once no write waits:\n{}",
        traced.join("\n")
    );
}

/// A quiet layer whose tail's segment has no place and is lent nothing,
/// with only whole-segment victims and no write landing (a write of 4 KiB
/// waits): built as the load's failure was after its fourth step, four
/// ways. It copies into the end segment's room, and the step that would
/// begin a segment is refused (one whole victim does not repay it): it does
/// not cycle, nothing is copied twice, and its log's end stops.
#[test]
fn a_quiet_layer_whose_victims_are_whole_segments_does_not_cycle() {
    for (victims, end) in [([15, 15], 8), ([15, 15], 4), ([14, 15], 12), ([12, 13], 4)] {
        let what = format!("quiet, victims {victims:?}, end {end}");
        let Walled {
            place: _place,
            source,
            writing,
            ..
        } = walled(&what, victims, end, false, 4096);
        let start = stats(&source, "v-0").end;
        let first_new = u32::try_from(start / SEGMENT).expect("an ordinal");
        source.hold_cleaning(false);
        thread::sleep(Duration::from_secs(4));
        let held = stats(&source, "v-0");
        thread::sleep(Duration::from_secs(2));
        let now = stats(&source, "v-0");
        let traced = source.traced(&LayerName::from("v-0"));
        let again = traced.iter().any(|line| {
            line.split(" victim ")
                .nth(1)
                .and_then(|victim| victim.split(' ').next())
                .and_then(|victim| victim.parse::<u32>().ok())
                .is_some_and(|victim| victim >= first_new)
        });
        assert!(
            !again,
            "{what}: nothing is copied twice:\n{}",
            traced.join("\n")
        );
        assert_eq!(now.end, held.end, "{what}: the log's end stops: {now:?}");
        assert!(
            now.end < start + 2 * SEGMENT,
            "{what}: within a segment more: {now:?}"
        );
        assert!(!writing.is_finished(), "{what}: the write waits: {now:?}");
    }
}

/// Watches `source`'s layer for `long`, its cleaning going on: no segment is
/// a victim twice (chosen, another chosen after it, then chosen again), none
/// the log reached past `start` is a victim, and the log's end stays within
/// `bound`.
fn copies_once(source: &Engine, start: u64, bound: u64, long: Duration, what: &str) {
    let first_new = u32::try_from(start / SEGMENT).expect("an ordinal");
    let began = Instant::now();
    while began.elapsed() < long {
        let now = stats(source, "v-0");
        let traced = source.traced(&LayerName::from("v-0"));
        assert!(
            now.end <= bound,
            "{what}: the log's end passes its start {start} plus the write's need and two segments: {now:?}\n{}",
            traced.join("\n")
        );
        let victims: Vec<u32> = traced
            .iter()
            .filter_map(|line| line.split(" victim ").nth(1))
            .filter_map(|victim| victim.split(' ').next())
            .filter_map(|victim| victim.parse().ok())
            .collect();
        let mut runs: Vec<u32> = victims.clone();
        runs.dedup();
        let mut seen = std::collections::BTreeSet::new();
        for victim in &runs {
            assert!(
                seen.insert(*victim),
                "{what}: segment {victim} is a victim twice: {runs:?}\n{}",
                traced.join("\n")
            );
            assert!(
                *victim < first_new,
                "{what}: segment {victim}, past the start, is a victim: {runs:?}\n{}",
                traced.join("\n")
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// The state in which the cleaner copied what it had copied: the batch for a
/// waiting write crosses into a segment it begins, and the loan that would
/// place it is held (the end segment's own lent, the next one late), as a
/// worker slow to answer holds it, for many of the cleaner's passes. Throughout, no segment is a victim twice and the log's
/// end stays within its start, the write's need and two segments: the
/// victims of a wait are the segments below where it began, a fixed set.
/// Let go, the push places what the batch began and the write lands.
#[test]
fn a_held_push_does_not_let_the_cleaner_copy_what_it_copied_for_a_waiting_write() {
    const LARGE: u64 = 2 * MIB + 128 * 1024;
    for (victims, end, placed) in [([2, 4], 4, false), ([8, 7], 8, true), ([4, 15], 8, false)] {
        let what = format!("victims {victims:?}, end {end}, placed {placed}, the push held");
        let state = walled(&what, victims, end, placed, LARGE);
        let start = stats(&state.source, "v-0").end;
        state
            .place
            .record
            .state
            .lock()
            .expect("record")
            .lends_before_held = Some(1);
        state.source.hold_cleaning(false);
        copies_once(
            &state.source,
            start,
            start + LARGE + 2 * MIB + 2 * SEGMENT,
            Duration::from_secs(2),
            &what,
        );
        state
            .place
            .record
            .state
            .lock()
            .expect("record")
            .lends_before_held = None;
        assert!(
            matches!(
                run_to_its_end(state, LARGE, &what),
                Ended::Written { .. } | Ended::Waits { .. }
            ),
            "{what}: it ends"
        );
    }
}

/// The quiet layer's question, the same way: the tail lent nothing and no
/// write landing (a write of 4 KiB waits), whole-segment victims, every
/// loan held for many passes. Nothing is a victim twice, and the log's end stays
/// within a segment more.
#[test]
fn a_held_push_does_not_let_a_quiet_layer_copy_what_it_copied() {
    for (victims, end) in [([15, 15], 8), ([15, 15], 4), ([14, 15], 12), ([12, 13], 4)] {
        let what = format!("quiet, victims {victims:?}, end {end}, the push held");
        let Walled {
            place,
            source,
            writing,
            ..
        } = walled(&what, victims, end, false, 4096);
        let start = stats(&source, "v-0").end;
        place.record.state.lock().expect("record").lends_before_held = Some(0);
        source.hold_cleaning(false);
        copies_once(
            &source,
            start,
            start + 2 * SEGMENT,
            Duration::from_secs(2),
            &what,
        );
        place.record.state.lock().expect("record").lends_before_held = None;
        thread::sleep(Duration::from_millis(500));
        copies_once(
            &source,
            start,
            start + 2 * SEGMENT,
            Duration::from_secs(1),
            &what,
        );
        assert!(!writing.is_finished(), "{what}: the write waits");
    }
}

/// The state of the load's second failure: a write waits, the copies made
/// for it land at the log's end and the write lands; then its tail's loan
/// and every grant are late, the tail lent nothing: the quiet layer's case
/// (#1732). For many passes, nothing is a victim twice, nothing the wait
/// copied is copied again, and the log's end stays within its start, the
/// write and two segments.
#[test]
fn after_a_waiting_write_lands_a_quiet_layer_under_a_held_loan_copies_nothing_twice() {
    const LARGE: u64 = 2 * MIB + 128 * 1024;
    for (victims, end, placed) in [([2, 4], 4, false), ([4, 15], 8, false), ([8, 7], 8, true)] {
        let what = format!("victims {victims:?}, end {end}, placed {placed}, then quiet");
        let Walled {
            place,
            source,
            writing,
            ..
        } = walled(&what, victims, end, placed, LARGE);
        let start = stats(&source, "v-0").end;
        source.hold_cleaning(false);
        let began = Instant::now();
        while !writing.is_finished() {
            if began.elapsed() > Duration::from_secs(10) {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        {
            let mut state = place.record.state.lock().expect("record");
            state.lends_before_held = Some(0);
            state.grants_held = true;
        }
        copies_once(
            &source,
            start,
            start + LARGE + 2 * MIB + 2 * SEGMENT,
            Duration::from_secs(3),
            &what,
        );
        let mut state = place.record.state.lock().expect("record");
        state.lends_before_held = None;
        state.grants_held = false;
    }
}

/// The state a second making of room was opened from: a short pool, no
/// write waiting, everything pushed and the tail's loan whole, and a victim
/// for ordinary cleaning (segment 0, a quarter read) whose first step does
/// not fit the end segment's room. A small write lands in that room, which
/// is what ordinary cleaning may copy for. Ordinary cleaning begins nothing
/// at a short pool: for two seconds the log's end stays in its segment, no
/// segment is begun and no copy for room is made.
#[test]
fn at_a_short_pool_ordinary_cleaning_begins_no_segment_and_opens_no_making_of_room() {
    let what = "ordinary cleaning at a short pool";
    let Unwritten {
        place: _place,
        source,
        disk,
        mut model,
        at,
        watch: _watch,
    } = unwritten(what, [4, 15], 15, true);
    let now = stats(&source, "v-0");
    assert!(
        now.pool_short && now.unlent.is_none() && now.pushed == now.end && now.room_wanted == 0,
        "{what}: the pool short, the tail pushed and its loan whole, no write waiting: {now:?}"
    );
    let segment = now.end / SEGMENT;
    let left = (segment + 1) * SEGMENT - now.end;
    assert!(
        left > 96 << 10,
        "{what}: the end segment has room for a small write: {left} left, {now:?}"
    );
    // What the write leaves is less than a step of the victim's copy.
    let write = (left - (64 << 10)) / 4096 * 4096;
    model.write(&disk, at + 8 * MIB, &pattern(900, write as usize));
    disk.flush().expect("a flush");
    let written = stats(&source, "v-0");
    assert_eq!(
        written.end / SEGMENT,
        segment,
        "{what}: the write lands in the end segment's room: {written:?}"
    );
    source.hold_cleaning(false);
    let began = Instant::now();
    while began.elapsed() < Duration::from_secs(2) {
        let now = stats(&source, "v-0");
        let traced = source.traced(&LayerName::from("v-0"));
        assert!(
            now.end / SEGMENT == segment
                && now.cleaner_begun_while_short == written.cleaner_begun_while_short,
            "{what}: ordinary cleaning began a segment at a short pool: {now:?}\n{}",
            traced.join("\n")
        );
        assert!(
            !traced.iter().any(|line| line.contains("for_room true")),
            "{what}: a making of room was opened: {now:?}\n{}",
            traced.join("\n")
        );
        thread::sleep(Duration::from_millis(20));
    }
    let traced = source.traced(&LayerName::from("v-0"));
    assert!(
        traced
            .iter()
            .any(|line| line.contains("victim 0 ") && line.contains("for_room false")),
        "{what}: ordinary cleaning chose segment 0: {:?}\n{}",
        stats(&source, "v-0"),
        traced.join("\n")
    );
    model.check(&disk);
}

/// A write that waits at a short pool, its asks for room refused until the
/// backoff between them is at its longest, and the layer's own give-back:
/// what it gave back is in the pool, and the write is granted it at the
/// push's next step, not after the rest of the backoff.
#[test]
fn a_write_waiting_behind_the_longest_backoff_goes_on_once_its_layer_gives_back() {
    let what = "a write behind the longest backoff, then a give-back";
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(what, WATCHED, &place, &[(&source, "v-0")]);
    let mut model = Model::new(SIZE);
    // No copy for room: only a grant ends the write's wait.
    source.hold_cleaning(true);
    source.hold_give_back(true);
    // Segment 0 written, and then over with zeros: nothing reads it.
    for index in 0..15 {
        model.write(&disk, index * PIECE, &pattern(index, PIECE as usize));
    }
    for index in 15..30 {
        model.write(&disk, index * PIECE, &pattern(index, PIECE as usize));
    }
    disk.flush().expect("a flush");
    model.zero(&disk, 0, 15 * PIECE);
    disk.flush().expect("a flush");
    // Both checkpoint slots placed and everything pushed while the pool has
    // room, as `walled` waits: at its reserve the push could place nothing.
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("both checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    let deadline = Instant::now() + Duration::from_secs(60);
    let ready = loop {
        let now = stats(&source, "v-0");
        if now.pool_short && now.pushed == now.end && now.unreached >= 1 {
            break now;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the pool short, all pushed, segment 0 unreached and not given back: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    };
    // A write past the end segment, into one with no place.
    let write = (ready.end / SEGMENT + 1) * SEGMENT - ready.end + MIB;
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, 16 * MIB, &pattern(900, write as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    // The asks refused until the backoff is at its longest, one just made.
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let now = stats(&source, "v-0");
        assert!(
            !writing.is_finished(),
            "{what}: the write waits while nothing is given back: {now:?}"
        );
        let (next, every) = now.room_asked;
        if now.room_wanted != 0
            && every == Duration::from_secs(1)
            && next >= Duration::from_millis(600)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the backoff at its longest: {now:?}"
        );
        thread::sleep(Duration::from_millis(2));
    }
    // When the next ask is due, by the backoff the refusals ran up: the
    // write goes on before it only if the give-back sent the ask at once.
    let (next, _) = stats(&source, "v-0").room_asked;
    let due = std::time::SystemTime::now() + next;
    source.hold_give_back(false);
    let deadline = Instant::now() + Duration::from_secs(3);
    let name = LayerName::from("v-0");
    // The trace's own times. What the rule says is the ask: made right
    // after the give-back, not at the backoff's next step. The write goes on
    // once the room granted is taken (its header written and made safe),
    // which under load is I/O of its own.
    let (given_back, asked) = loop {
        let traced = source.traced(&name);
        let given = traced
            .iter()
            .position(|line| line.contains("given back 1 segments: [0]"));
        let asked = given.and_then(|given| {
            traced[given..]
                .iter()
                .find(|line| line.contains("room for the waiting write asked for"))
                .map(|line| traced_at(line))
        });
        if let (Some(given), Some(asked)) = (given, asked) {
            break (traced_at(&traced[given]), asked);
        }
        assert!(
            Instant::now() < deadline,
            "{what}: segment 0 given back and room asked for after it: {:?}\n{}",
            stats(&source, "v-0"),
            traced.join("\n")
        );
        thread::sleep(Duration::from_millis(5));
    };
    let after = asked.duration_since(given_back).unwrap_or_default();
    let early = due.duration_since(asked).unwrap_or_default();
    let traced = source.traced(&name);
    // Before the backoff's next ask only when the give-back itself came
    // before it: a give-back after it leaves the due telling nothing of the
    // reset (the ask within 250 ms of the give-back says it all then).
    assert!(
        after < Duration::from_millis(250) && (given_back >= due || asked < due),
        "{what}: room asked for {after:?} after the give-back and {early:?} before the backoff's next ask, which it must come before when the give-back came before it: {:?}\n{}",
        stats(&source, "v-0"),
        traced.join("\n")
    );
    eprintln!(
        "virtax-backoff: room asked for {after:?} after the give-back, {early:?} before the backoff's next ask"
    );
    within_a_minute(&place, "the write, its room taken", &source, &["v-0"], {
        let writing = writing;
        move || writing.join().expect("the write")
    })
    .check(&disk);
}

/// Two writers at a short pool, one with a hot spot. Writer A waits, and a
/// making of room begins below the log's end: every segment there is read
/// whole, so nothing pays for A, and room from outside lets it land in a
/// fresh segment. A then writes over what it wrote but a piece: that
/// segment, past where the making began, is light. Writer B waits next:
/// its wait re-bases the making, so the light segment is among its victims,
/// and B's write ends by a copy of what A wrote during the making, with no
/// room from outside.
#[test]
fn a_write_waiting_after_another_wrote_over_its_fresh_data_is_paid_with_that_segment() {
    let what = "two writers, the hot spot";
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(what, WATCHED, &place, &[(&source, "v-0")]);
    let mut model = Model::new(SIZE);
    source.hold_cleaning(true);
    // Read whole: pieces up to the end of segment 2 at least, the last
    // segment full, so a write of a segment's size begins a fresh one.
    let mut at = 0u64;
    loop {
        let end = stats(&source, "v-0").end;
        if end / SEGMENT >= 2 && end % SEGMENT + PIECE + 2 * 4096 > SEGMENT {
            break;
        }
        model.write(&disk, at, &pattern(at / PIECE, PIECE as usize));
        disk.flush().expect("a flush");
        at += PIECE;
    }
    // Both checkpoint slots placed and everything pushed while the pool has
    // room, as `walled` waits: at its reserve the push could place nothing.
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("both checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    let deadline = Instant::now() + Duration::from_secs(60);
    let ready = loop {
        let now = stats(&source, "v-0");
        if now.pool_short && now.pushed == now.end {
            break now;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the pool short, all pushed: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    };
    let heavy = ready.end / SEGMENT;
    // Writer A: a segment's worth and a MiB, past the full end segment.
    let a_at = 12 * MIB;
    let a_len = SEGMENT + MIB;
    assert!(at <= a_at, "{what}: what is read whole lies below A's");
    let spawn = |mut model: Model, at: u64, len: u64, seed: u64| {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            model.write(&disk, at, &pattern(seed, len as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let writing = spawn(model, a_at, a_len, 900);
    source.hold_cleaning(false);
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0 && now.making_from.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: A waits and a making of room begins: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(300));
    assert!(
        !writing.is_finished(),
        "{what}: nothing below the making's start pays for A"
    );
    source.hold_cleaning(true);
    hand_back(&place, 3);
    let mut model = within_a_minute(
        &place,
        "A's write, with room from outside",
        &source,
        &["v-0"],
        move || writing.join().expect("A's write"),
    );
    fill_to(&place, KEPT);
    // The hot spot: A writes over what it wrote, but its first piece.
    model.zero(&disk, a_at + PIECE, a_len - PIECE);
    disk.flush().expect("a flush");
    let landed = stats(&source, "v-0");
    let light = heavy + 1;
    assert!(
        landed.end / SEGMENT > light
            && landed
                .live
                .get(&u32::try_from(light).expect("an ordinal"))
                .is_some_and(|live| *live < SEGMENT / 4)
            && landed
                .making_from
                .is_some_and(|from| from / SEGMENT <= heavy),
        "{what}: segment {light}, A's, light and past where the making began, the end past it: {landed:?}"
    );
    // Writer B: past the end segment's room.
    let b_len = (landed.end / SEGMENT + 1) * SEGMENT - landed.end + MIB;
    let writing = spawn(model, 24 * MIB, b_len, 950);
    let deadline = Instant::now() + Duration::from_secs(180);
    while stats(&source, "v-0").room_wanted == 0 {
        assert!(
            !writing.is_finished() && Instant::now() < deadline,
            "{what}: B waits"
        );
        thread::sleep(Duration::from_millis(5));
    }
    source.hold_cleaning(false);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !writing.is_finished() {
        let now = stats(&source, "v-0");
        assert!(
            Instant::now() < deadline,
            "{what}: B's write ends by a copy of segment {light}, with no room from outside: {now:?}\n{}",
            source.traced(&LayerName::from("v-0")).join("\n")
        );
        thread::sleep(Duration::from_millis(10));
    }
    let traced = source.traced(&LayerName::from("v-0"));
    assert!(
        traced.iter().any(
            |line| line.contains(&format!("victim {light} ")) && line.contains("for_room true")
        ),
        "{what}: segment {light} copied for B's room: {}",
        traced.join("\n")
    );
    let model = writing.join().expect("B's write");
    model.check(&disk);
}

/// A pass chosen for a waiting write, held after its first step: the write
/// lands meanwhile with room from outside, and once the pass is let go it
/// takes no step more. The next copy is a new pass's, after a victim chosen
/// anew.
#[test]
fn a_pass_for_a_waiting_write_stops_at_its_next_step_once_no_write_waits() {
    const SMALL: u64 = 512 * 1024;
    let what = "victims [4, 15], end 8, no place, a pass held after a step";
    let Walled {
        place,
        source,
        writing,
        ..
    } = walled(what, [4, 15], 8, false, SMALL);
    let name = LayerName::from("v-0");
    source.hold_copy_steps_after(&name, Some(1));
    source.hold_cleaning(false);
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let traced = source.traced(&name);
        let chosen = traced
            .iter()
            .position(|line| line.contains(" victim ") && line.contains("for_room true"));
        if chosen.is_some_and(|chosen| traced[chosen..].iter().any(|line| line.contains(" copy ")))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: a pass for the write takes its first step: {}",
            traced.join("\n")
        );
        thread::sleep(Duration::from_millis(5));
    }
    // Held before its second step; its first leaves the write waiting.
    thread::sleep(Duration::from_millis(200));
    assert!(
        !writing.is_finished(),
        "{what}: the write waits after one step"
    );
    hand_back(&place, 4);
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let now = stats(&source, "v-0");
        if writing.is_finished() && now.room_wanted == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the write lands with room from outside: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    // The last line before the pass is let go, stamped with its time: what
    // follows it in the trace came after.
    let last = source.traced(&name).last().cloned().expect("a trace");
    let copied = stats(&source, "v-0").copied;
    source.hold_copy_steps_after(&name, None);
    thread::sleep(Duration::from_secs(1));
    let traced = source.traced(&name);
    let from = traced
        .iter()
        .position(|line| *line == last)
        .unwrap_or_else(|| {
            panic!("{what}: the trace still holds its line before the pass was let go")
        });
    let after = &traced[from + 1..];
    let next = after
        .iter()
        .position(|line| line.contains(" victim "))
        .unwrap_or(after.len());
    assert!(
        !after[..next].iter().any(|line| line.contains(" copy ")),
        "{what}: the held pass took a step after its write landed (copied {copied} before): {}",
        traced.join("\n")
    );
    let _ = writing.join().expect("the write");
}

/// States whose next checkpoint has no place for its slot, the end segment
/// none either: the tail's loan must leave a return for it, so a batch pays
/// for one place more. Two victims that fit beside the write pay for both
/// (written); one that fits, the other too heavy to fit with it, pays for
/// the end segment's place only (waits), where with the slot placed it is
/// written.
#[test]
fn a_waiting_writes_batch_pays_for_the_next_checkpoints_place_too() {
    const SMALL: u64 = 512 * 1024;
    let mut ended = Vec::new();
    for (victims, slots, written) in [
        ([1, 1], 1, true),
        ([2, 2], 1, true),
        ([1, 15], 1, false),
        ([1, 15], 2, true),
    ] {
        let lacking = 2 - slots as u64;
        assert_eq!(
            expected_lacking(victims, 4, false, SMALL, lacking),
            Some(written),
            "the count says so"
        );
        let what = format!("victims {victims:?}, end 4, no place, {slots} slot(s), write {SMALL}");
        let state = walled_slots(&what, victims, 4, false, SMALL, slots);
        let got = run_to_its_end(state, SMALL, &what);
        match written {
            true => assert_eq!(
                got,
                Ended::Written { refused: false },
                "{what}: written without room from outside, and no copy refused"
            ),
            false => assert!(
                matches!(got, Ended::Waits { .. }),
                "{what}: waits, the checkpoint's place not paid for: {got:?}"
            ),
        }
        ended.push((what, got));
    }
    eprintln!("virtax-checkpoint-place-states: {ended:?}");
}

/// Writer B waits at a short pool for two segments, and a making of room
/// begins below the log's end: everything there is read whole. One segment
/// from outside places the first B needs; B still waits for the second.
/// Writer A then writes over the pieces of the segment the making began in,
/// and of the one below, but one of each, and a fresh piece: appends that
/// land, the piece in the segment placed, while B waits. They re-base the
/// making, so the segment it began in is among B's victims too: the copies
/// of both pay for the two segments B needs then, and B's write ends with
/// no more room from outside. Without the re-base only the one below is
/// copied, and B waits.
#[test]
fn a_write_landing_while_another_waits_re_bases_the_making_of_room() {
    let what = "an append landing while a write waits";
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(what, WATCHED, &place, &[(&source, "v-0")]);
    let mut model = Model::new(SIZE);
    source.hold_cleaning(true);
    // Read whole: pieces up to the end of segment 2 at least, the last
    // segment full. Where each piece landed is kept.
    let mut at = 0u64;
    let mut landed: Vec<(u64, u64)> = Vec::new();
    loop {
        let end = stats(&source, "v-0").end;
        if end / SEGMENT >= 2 && end % SEGMENT + PIECE + 2 * 4096 > SEGMENT {
            break;
        }
        model.write(&disk, at, &pattern(at / PIECE, PIECE as usize));
        disk.flush().expect("a flush");
        landed.push((at, (stats(&source, "v-0").end - 1) / SEGMENT));
        at += PIECE;
    }
    // Both checkpoint slots placed and everything pushed while the pool has
    // room, as `walled` waits: at its reserve the push could place nothing.
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("both checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    let deadline = Instant::now() + Duration::from_secs(60);
    let ready = loop {
        let now = stats(&source, "v-0");
        if now.pool_short && now.pushed == now.end {
            break now;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the pool short, all pushed: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    };
    let heavy = ready.end / SEGMENT;
    let pieces_in = |segment: u64| -> Vec<u64> {
        let pieces: Vec<u64> = landed
            .iter()
            .filter(|(_, ordinal)| *ordinal == segment)
            .map(|(at, _)| *at)
            .collect();
        assert!(
            pieces.len() >= 8 && pieces.windows(2).all(|pair| pair[1] == pair[0] + PIECE),
            "{what}: segment {segment} holds pieces in a row, read whole: {pieces:?}"
        );
        pieces
    };
    let lightened = [pieces_in(heavy - 1), pieces_in(heavy)];
    // Writer B: past the full end segment and one more.
    let b_len = SEGMENT + MIB;
    // Straight to the disk, recorded in the model once it has landed.
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            disk.write(16 * MIB, &pattern(950, b_len as usize))
                .expect("B's write");
            disk.flush().expect("a flush");
        })
    };
    source.hold_cleaning(false);
    let deadline = Instant::now() + Duration::from_secs(180);
    let began = loop {
        let now = stats(&source, "v-0");
        if now.room_wanted != 0
            && let Some(from) = now.making_from
        {
            break from;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: B waits and a making of room begins: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    };
    thread::sleep(Duration::from_millis(300));
    assert!(
        !writing.is_finished(),
        "{what}: nothing below the making's start pays for B"
    );
    source.hold_cleaning(true);
    assert_eq!(
        began / SEGMENT,
        heavy,
        "{what}: the making began in segment {heavy}"
    );
    // The first segment B needs, from outside: B still waits for the next.
    hand_back(&place, 1);
    let deadline = Instant::now() + Duration::from_secs(180);
    while free(&place) > KEPT {
        assert!(
            Instant::now() < deadline,
            "{what}: the segment from outside taken for B"
        );
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(200));
    assert!(
        !writing.is_finished(),
        "{what}: B waits for its second segment"
    );
    // Writer A: over the pieces of segments `heavy` and the one below but
    // the first of each, and a fresh piece landing in the segment placed,
    // while B waits.
    let mut model = {
        let disk = Arc::clone(&disk);
        within_a_minute(
            &place,
            "A's writes, landing while B waits",
            &source,
            &["v-0"],
            move || {
                for pieces in &lightened {
                    let count = pieces.len() as u64;
                    model.zero(&disk, pieces[0] + PIECE, (count - 1) * PIECE);
                }
                disk.flush().expect("a flush");
                model.write(&disk, 28 * MIB, &pattern(980, PIECE as usize));
                disk.flush().expect("a flush");
                model
            },
        )
    };
    let now = stats(&source, "v-0");
    let traced = source.traced(&LayerName::from("v-0"));
    assert!(
        now.end / SEGMENT > heavy
            && now.making_from.is_some_and(|from| from / SEGMENT > heavy)
            && traced.iter().any(|line| line.contains("re-based")
                && line.contains("the guest wrote while a write waits")),
        "{what}: A's append, landing while B waits, re-based the making past segment {heavy}: {now:?}\n{}",
        traced.join("\n")
    );
    source.hold_cleaning(false);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !writing.is_finished() {
        assert!(
            Instant::now() < deadline,
            "{what}: B's write ends by a copy of segment {heavy}, with no more room from outside: {:?}\n{}",
            stats(&source, "v-0"),
            source.traced(&LayerName::from("v-0")).join("\n")
        );
        thread::sleep(Duration::from_millis(10));
    }
    let traced = source.traced(&LayerName::from("v-0"));
    assert!(
        traced.iter().any(
            |line| line.contains(&format!("victim {heavy} ")) && line.contains("for_room true")
        ),
        "{what}: segment {heavy} copied for B's room: {}",
        traced.join("\n")
    );
    writing.join().expect("B's write");
    model.wrote(16 * MIB, &pattern(950, b_len as usize));
    model.check(&disk);
}

/// When a line of a layer's trace was made, from its stamp.
fn traced_at(line: &str) -> std::time::SystemTime {
    let number = |key: &str| -> u64 {
        line.split(key)
            .nth(1)
            .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|digits| digits.parse().ok())
            .unwrap_or_else(|| panic!("a stamped trace line: {line}"))
    };
    std::time::UNIX_EPOCH
        + Duration::from_secs(number("tv_sec: "))
        + Duration::from_nanos(number("tv_nsec: "))
}

/// Two writes wait, their waits overlapping: the first long, the second
/// begun once the first has waited three seconds. One segment from outside
/// lets the first land (it needs one; the second, two). Then the layer is
/// not said waiting for two seconds until the second has itself waited
/// that long: the age it tells is the oldest write waiting now, and no
/// write's start outlives it.
#[test]
fn the_age_of_a_wait_is_the_oldest_write_waiting_now() {
    let what = "two overlapping waits";
    let place = short_place(16);
    let volume = VolumeName::from("v");
    const SIZE: u64 = 32 * MIB;
    const LONG: Duration = Duration::from_secs(2);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(what, WATCHED, &place, &[(&source, "v-0")]);
    let mut model = Model::new(SIZE);
    // No copy for room: only room from outside ends a wait.
    source.hold_cleaning(true);
    // Read whole, up to a full end segment past segment 2.
    let mut at = 0u64;
    loop {
        let end = stats(&source, "v-0").end;
        if end / SEGMENT >= 2 && end % SEGMENT + PIECE + 2 * 4096 > SEGMENT {
            break;
        }
        model.write(&disk, at, &pattern(at / PIECE, PIECE as usize));
        disk.flush().expect("a flush");
        at += PIECE;
    }
    let mut moving = Moving::traced(&source, "v-0");
    loop {
        let now = stats(&source, "v-0");
        if now.checkpoint_segments == 2 && now.pushed == now.end {
            break;
        }
        moving.goes_on("both checkpoint slots placed, everything pushed", &now);
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !stats(&source, "v-0").pool_short {
        assert!(Instant::now() < deadline, "{what}: the pool short");
        thread::sleep(Duration::from_millis(5));
    }
    let name = LayerName::from("v-0");
    // When writes needing more than `more` bytes were traced waiting.
    let waits_traced = |source: &Engine, more: u64| -> Vec<std::time::SystemTime> {
        source
            .traced(&name)
            .iter()
            .filter(|line| line.contains("guest waits through"))
            .filter(|line| {
                line.split("needing ")
                    .nth(1)
                    .and_then(|rest| rest.split(' ').next())
                    .and_then(|needing| needing.parse::<u64>().ok())
                    .is_some_and(|needing| needing > more)
            })
            .map(|line| traced_at(line))
            .collect()
    };
    let write = |at: u64, len: u64, seed: u64| {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            disk.write(at, &pattern(seed, len as usize))
                .expect("a write");
            disk.flush().expect("a flush");
        })
    };
    // The first: a MiB past the full end segment, one segment.
    let first = write(16 * MIB, MIB, 900);
    let deadline = Instant::now() + Duration::from_secs(180);
    while waits_traced(&source, 0).is_empty() {
        assert!(Instant::now() < deadline, "{what}: the first write waits");
        thread::sleep(Duration::from_millis(5));
    }
    // Its wait is stamped just after it is traced.
    let first_since = loop {
        let since = stats(&source, "v-0").waiting_since;
        if since != 0 {
            break since;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the first write's wait stamped"
        );
        thread::sleep(Duration::from_millis(1));
    };
    thread::sleep(Duration::from_secs(3));
    assert!(
        source.waiting_volumes(LONG).contains(&volume),
        "{what}: the first has waited three seconds, and is said waiting: {:?}",
        stats(&source, "v-0")
    );
    // The second: five MiB, two segments.
    let second = write(20 * MIB, 5 * MIB, 950);
    let deadline = Instant::now() + Duration::from_secs(180);
    // The second, told from the first by what it needs.
    let second_began = loop {
        if let Some(began) = waits_traced(&source, 4 * MIB).first() {
            break *began;
        }
        assert!(Instant::now() < deadline, "{what}: the second write waits");
        thread::sleep(Duration::from_millis(5));
    };
    hand_back(&place, 1);
    let deadline = Instant::now() + Duration::from_secs(180);
    while !first.is_finished() {
        assert!(
            Instant::now() < deadline,
            "{what}: the first lands with a segment from outside"
        );
        thread::sleep(Duration::from_millis(2));
    }
    let now = stats(&source, "v-0");
    let waited = std::time::SystemTime::now()
        .duration_since(second_began)
        .unwrap_or_default();
    assert!(!second.is_finished(), "{what}: the second still waits");
    assert!(
        waited < LONG,
        "{what}: the first landed {waited:?} into the second's wait, too late to tell"
    );
    // The stamps are the engine's own milliseconds: the second's is the
    // first's and the three seconds between them.
    assert!(
        !source.waiting_volumes(LONG).contains(&volume) && now.waiting_since >= first_since + 3000,
        "{what}: once the first landed, the age told is the second's own ({waited:?}), not the first's: said {}, since {} against the first's {first_since}: {now:?}\n{}",
        source.waiting_volumes(LONG).contains(&volume),
        now.waiting_since,
        source.traced(&name).join("\n")
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !source.waiting_volumes(LONG).contains(&volume) {
        assert!(
            !second.is_finished() && Instant::now() < deadline,
            "{what}: the second, waiting {LONG:?} itself, is said waiting: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(10));
    }
    hand_back(&place, 4);
    within_a_minute(
        &place,
        "the second write, with room from outside",
        &source,
        &["v-0"],
        move || second.join().expect("the second write"),
    );
    first.join().expect("the first write");
    model.wrote(16 * MIB, &pattern(900, MIB as usize));
    model.wrote(20 * MIB, &pattern(950, 5 * MIB as usize));
    model.check(&disk);
}

/// A live layer opened while the pool is short, between two looks at the
/// worker's room: it starts short, as the last look said, rather than free
/// to run ahead until the next look; and one opened once the room has come
/// back starts with room.
#[test]
fn a_live_layer_opened_between_looks_starts_from_what_the_last_look_said() {
    let place = short_place(48);
    let source = place.worker("worker-0");
    fill_to(&place, KEPT);
    place
        .record
        .put("a", DISK, &[], Some("a-0"), Some("worker-0"));
    let _a = source.warm(&VolumeName::from("a")).expect("warm");
    let began = Instant::now();
    while !stats(&source, "a-0").pool_short {
        assert!(
            began.elapsed() < Duration::from_secs(10),
            "a look says the pool short"
        );
        thread::sleep(Duration::from_millis(5));
    }
    place
        .record
        .put("b", DISK, &[], Some("b-0"), Some("worker-0"));
    let _b = source.warm(&VolumeName::from("b")).expect("warm");
    let seeded = |layer: &str| {
        source
            .traced(&LayerName::from(layer))
            .into_iter()
            .find(|line| line.contains("opened between looks"))
    };
    let said = seeded("b-0").expect("b-0 starts from the last look");
    assert!(said.contains("short: true"), "{said}");
    hand_back(&place, 24);
    let began = Instant::now();
    while stats(&source, "a-0").pool_short {
        assert!(
            began.elapsed() < Duration::from_secs(10),
            "a look says the room back"
        );
        thread::sleep(Duration::from_millis(5));
    }
    place
        .record
        .put("c", DISK, &[], Some("c-0"), Some("worker-0"));
    let _c = source.warm(&VolumeName::from("c")).expect("warm");
    let said = seeded("c-0").expect("c-0 starts from the last look");
    assert!(said.contains("short: false, may begin 1"), "{said}");
}

/// A layer opened after a spell with no live layer here starts as on a first
/// look, not from the last look before that spell: the pool was short then,
/// the room came back while no layer was here to look, and the new layer is
/// not seeded short from a look of any age.
#[test]
fn a_layer_opened_after_no_layer_was_here_is_not_seeded_from_an_old_look() {
    let place = short_place(48);
    let source = place.worker("worker-0");
    fill_to(&place, KEPT);
    place
        .record
        .put("a", DISK, &[], Some("a-0"), Some("worker-0"));
    let _a = source.warm(&VolumeName::from("a")).expect("warm");
    let began = Instant::now();
    while !stats(&source, "a-0").pool_short {
        assert!(
            began.elapsed() < Duration::from_secs(10),
            "a look says the pool short"
        );
        thread::sleep(Duration::from_millis(5));
    }
    drop(_a);
    source
        .drop_volume(&VolumeName::from("a"))
        .expect("a dropped: no live layer is here");
    // Looks with no live layer here, while the room comes back.
    thread::sleep(Duration::from_millis(500));
    hand_back(&place, 24);
    place
        .record
        .put("b", DISK, &[], Some("b-0"), Some("worker-0"));
    let _b = source.warm(&VolumeName::from("b")).expect("warm");
    let seeded: Vec<String> = source
        .traced(&LayerName::from("b-0"))
        .into_iter()
        .filter(|line| line.contains("opened between looks"))
        .collect();
    assert!(
        seeded.iter().all(|line| !line.contains("short: true")),
        "b-0 is seeded short from a look before no layer was here: {seeded:?}"
    );
}

/// `writers` writes of the guest's, each on a thread of its own, wait at once
/// for room a pool with no reserve left cannot give: while they wait, each
/// looks at most every ROOM_LOOK_EVERY (20 ms) and they never wake each
/// other; room from outside lets every one of them go on, each written as it
/// was asked.
fn waiting_writes_do_not_wake_each_other(writers: u64) {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    source.hold_cleaning(true);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "writes that wait together",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    scribble(&mut model, &disk, 7, 50);
    disk.flush().expect("a flush");
    settle(&source);
    fill_to(&place, 0);
    // The writes begin once the layer has seen the pool short, as a look late
    // on a loaded host would else let them begin segments first.
    let since = Instant::now();
    loop {
        let now = stats(&source, "v-0");
        if now.pool_short || now.short {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the layer sees the pool short: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let each = DISK / writers;
    let threads: Vec<_> = (0..writers)
        .map(|writer| {
            let disk = Arc::clone(&disk);
            thread::spawn(move || {
                disk.write(writer * each, &pattern(writer + 11, each as usize))
                    .expect("a write");
            })
        })
        .collect();
    // Writes queued while one waits go in its batch and wait inside it: at
    // least two wait on their own, and no more than `writers`.
    let since = Instant::now();
    while stats(&source, "v-0").waiters < 2 {
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the writes wait: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_millis(300));
    let before = stats(&source, "v-0").room_looks;
    thread::sleep(Duration::from_secs(2));
    let looks = stats(&source, "v-0").room_looks - before;
    // On its own a write that waits looks every 20 ms: 100 looks in 2 s,
    // twice that allowed for a loaded host, for each of at most `writers`.
    // Writes that woke each other looked thousands of times a second.
    let waiting = stats(&source, "v-0").waiters;
    assert!(
        looks <= writers * 200,
        "{waiting} writes waiting (of {writers}) looked {looks} times in 2 s"
    );
    // Some writes may find room the others' batches left and end; those
    // still waiting are no fewer than the waiters the layer counts.
    let unfinished = threads
        .iter()
        .filter(|thread| !thread.is_finished())
        .count() as u64;
    assert!(
        unfinished >= 2 && unfinished >= waiting,
        "the writes wait: {unfinished} of {writers} unfinished, {waiting} waiting"
    );
    hand_back(&place, usize::MAX);
    within_a_minute(
        &place,
        "the writes once room came",
        &source,
        &["v-0"],
        move || {
            for thread in threads {
                thread.join().expect("a write");
            }
        },
    );
    for writer in 0..writers {
        let mut read = vec![0; each as usize];
        disk.read(writer * each, &mut read).expect("a read");
        assert!(
            read == pattern(writer + 11, each as usize),
            "write {writer} reads back as it was asked"
        );
    }
}

#[test]
fn two_writes_waiting_for_room_do_not_wake_each_other() {
    waiting_writes_do_not_wake_each_other(2);
}

#[test]
fn eight_writes_waiting_for_room_do_not_wake_each_other() {
    waiting_writes_do_not_wake_each_other(8);
}

/// A write that waits for room at a pool with no reserve left waits no more
/// once the session it was asked in has ended, and is not written. A write
/// of no session beside it waits on and is written once room comes.
#[test]
fn a_write_waiting_for_room_whose_session_ends_is_not_written_and_others_wait_on() {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    source.hold_cleaning(true);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a write whose session ends",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    scribble(&mut model, &disk, 7, 50);
    disk.flush().expect("a flush");
    settle(&source);
    fill_to(&place, 0);
    let since = Instant::now();
    loop {
        let now = stats(&source, "v-0");
        if now.pool_short || now.short {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the layer sees the pool short: {now:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    // Each larger than what the live layer holds a place for.
    let each = DISK / 2;
    let ended = Arc::new(AtomicBool::new(false));
    let ending = {
        let disk = Arc::clone(&disk);
        let ended = Arc::clone(&ended);
        thread::spawn(move || {
            let _serving = virtax_storage::engine::serving::Serving::begin(ended);
            disk.write(0, &pattern(21, each as usize))
        })
    };
    let since = Instant::now();
    while stats(&source, "v-0").room_wanted == 0 {
        assert!(!ending.is_finished(), "the write waits for room");
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the write waits: {:?}",
            stats(&source, "v-0")
        );
        thread::sleep(Duration::from_millis(5));
    }
    let going_on = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            disk.write(each, &pattern(22, each as usize))
                .expect("a write of no session");
        })
    };
    thread::sleep(Duration::from_millis(300));
    assert!(
        !ending.is_finished() && !going_on.is_finished(),
        "both writes wait"
    );
    let end = stats(&source, "v-0").end;
    ended.store(true, Ordering::Release);
    let since = Instant::now();
    while !ending.is_finished() {
        assert!(
            since.elapsed() < Duration::from_secs(1),
            "the write whose session ended waits no more"
        );
        thread::sleep(Duration::from_millis(5));
    }
    assert!(
        matches!(ending.join().expect("the write"), Err(DiskError::Ended(_))),
        "the write whose session ended is not written"
    );
    thread::sleep(Duration::from_millis(300));
    assert!(!going_on.is_finished(), "the write of no session waits on");
    assert_eq!(
        stats(&source, "v-0").end,
        end,
        "nothing is appended while the other write waits"
    );
    hand_back(&place, usize::MAX);
    within_a_minute(
        &place,
        "the write once room came",
        &source,
        &["v-0"],
        move || {
            going_on.join().expect("a write");
        },
    );
    // The model has the write of no session and not the other: the disk
    // reads as it says.
    model.wrote(each, &pattern(22, each as usize));
    model.check(&disk);
}

/// A write of one volume waits at a short pool, behind the longest backoff
/// its refused asks ran up; another volume's layer then gives a segment
/// back. The waiting write asks for room at once (within 100 ms of the
/// give-back), not at its backoff's next step.
#[test]
fn a_write_waiting_for_room_asks_at_once_when_another_layer_gives_room_back() {
    let what = "a write behind the longest backoff, then another layer's give-back";
    let place = short_place(24);
    const SIZE: u64 = 32 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .put("w", SIZE, &[], Some("w-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let waiting = source.warm(&VolumeName::from("v")).expect("warm v");
    let giving = source.warm(&VolumeName::from("w")).expect("warm w");
    let _watch = watch(what, WATCHED, &place, &[(&source, "v-0"), (&source, "w-0")]);
    // No copy for room, and nothing given back until w gives its own.
    source.hold_cleaning(true);
    source.hold_give_back(true);
    let mut model = Model::new(SIZE);
    // w: segment 0 written, and then over with zeros: nothing reads it.
    let mut other = Model::new(SIZE);
    for index in 0..15 {
        other.write(&giving, index * PIECE, &pattern(index, PIECE as usize));
    }
    for index in 15..30 {
        other.write(&giving, index * PIECE, &pattern(index, PIECE as usize));
    }
    other.zero(&giving, 0, 15 * PIECE);
    giving.flush().expect("a flush");
    // v: written fresh, nothing of it to give back.
    for index in 0..30 {
        model.write(
            &waiting,
            index * PIECE,
            &pattern(100 + index, PIECE as usize),
        );
    }
    waiting.flush().expect("a flush");
    model.write(&waiting, 0, &pattern(200, PIECE as usize));
    waiting.flush().expect("a flush");
    // Both layers' checkpoint slots placed and everything pushed while the
    // pool has room.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let theirs = stats(&source, "w-0");
        let mine = stats(&source, "v-0");
        if theirs.checkpoint_segments == 2
            && theirs.pushed == theirs.end
            && mine.checkpoint_segments == 2
            && mine.pushed == mine.end
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: both layers' checkpoints placed, everything pushed: {mine:?} {theirs:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    fill_to(&place, KEPT);
    let deadline = Instant::now() + Duration::from_secs(60);
    let ready = loop {
        let now = stats(&source, "v-0");
        let theirs = stats(&source, "w-0");
        if now.pool_short && now.pushed == now.end && theirs.unreached >= 1 {
            break now;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the pool short, v all pushed, w's segment 0 unreached: {now:?} {theirs:?}"
        );
        thread::sleep(Duration::from_millis(5));
    };
    // v writes past its end segment, into one with no place.
    let write = (ready.end / SEGMENT + 1) * SEGMENT - ready.end + MIB;
    let writing = {
        let disk = Arc::clone(&waiting);
        thread::spawn(move || {
            model.write(&disk, 16 * MIB, &pattern(900, write as usize));
            disk.flush().expect("a flush");
            model
        })
    };
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let now = stats(&source, "v-0");
        assert!(!writing.is_finished(), "{what}: the write waits: {now:?}");
        let (next, every) = now.room_asked;
        if now.room_wanted != 0
            && every == Duration::from_secs(1)
            && next >= Duration::from_millis(600)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the backoff at its longest: {now:?}"
        );
        thread::sleep(Duration::from_millis(2));
    }
    let (next, _) = stats(&source, "v-0").room_asked;
    let due = std::time::SystemTime::now() + next;
    source.hold_give_back(false);
    let deadline = Instant::now() + Duration::from_secs(3);
    let (given_back, asked) = loop {
        let theirs = source.traced(&LayerName::from("w-0"));
        let given = theirs
            .iter()
            .find(|line| line.contains("given back 1 segments: [0]"))
            .map(|line| traced_at(line));
        let asked = given.and_then(|given| {
            source
                .traced(&LayerName::from("v-0"))
                .iter()
                .filter(|line| line.contains("room for the waiting write asked for"))
                .map(|line| traced_at(line))
                .find(|at| *at >= given)
        });
        if let (Some(given), Some(asked)) = (given, asked) {
            break (given, asked);
        }
        assert!(
            Instant::now() < deadline,
            "{what}: w's segment 0 given back and v's room asked for after it: {:?} {:?}",
            stats(&source, "v-0"),
            stats(&source, "w-0")
        );
        thread::sleep(Duration::from_millis(5));
    };
    let after = asked.duration_since(given_back).unwrap_or_default();
    assert!(
        after < Duration::from_millis(100) && (given_back >= due || asked < due),
        "{what}: room asked for {after:?} after the other layer's give-back, the backoff's next ask due {:?} after the give-back",
        due.duration_since(given_back).unwrap_or_default()
    );
    eprintln!("virtax-room-back: room asked for {after:?} after another layer's give-back");
    // The write wants more than the one segment w gave back.
    hand_back(&place, usize::MAX);
    within_a_minute(&place, "the write, its room taken", &source, &["v-0"], {
        let writing = writing;
        move || writing.join().expect("the write")
    })
    .check(&waiting);
}

/// Many layers wait for room at a pool that has none, and room comes back
/// from outside in a stream of small returns (one every 5 ms for 2 s): the
/// asks stay bounded, each layer trying for room no more than once in
/// ROOM_ASKED_FIRST (50 ms), a grant and a loan asked each time: about 80
/// asks a layer in 2 s at the most.
#[test]
fn room_coming_back_in_a_stream_of_small_returns_asks_no_more_than_once_in_50_ms_a_layer() {
    const LAYERS: u64 = 4;
    let place = short_place(32);
    for index in 0..LAYERS {
        place.record.put(
            &format!("v{index}"),
            DISK,
            &[],
            Some(&format!("v{index}-0")),
            Some("worker-0"),
        );
    }
    let asked = Arc::new(AtomicU64::new(0));
    let counting = Arc::new(Asks {
        inner: place.record.view("worker-0"),
        asked: Arc::clone(&asked),
    });
    let source = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: counting,
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    source.hold_cleaning(true);
    let disks: Vec<_> = (0..LAYERS)
        .map(|index| {
            source
                .warm(&VolumeName::from(format!("v{index}").as_str()))
                .expect("warm")
        })
        .collect();
    for (index, disk) in disks.iter().enumerate() {
        let mut model = Model::new(DISK);
        scribble(&mut model, disk, 30 + index as u64, 20);
        disk.flush().expect("a flush");
    }
    settle(&source);
    fill_to(&place, 0);
    let writing: Vec<_> = disks
        .iter()
        .map(|disk| {
            let disk = Arc::clone(disk);
            thread::spawn(move || {
                for round in 0..20u64 {
                    let _ = disk.write(0, &pattern(round + 77, (2 * MIB) as usize));
                }
                let _ = disk.flush();
            })
        })
        .collect();
    let since = Instant::now();
    while source.waiting_volumes(Duration::from_secs(1)).len() < LAYERS as usize {
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "every layer waits for room"
        );
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_millis(300));
    let before = asked.load(Ordering::SeqCst);
    thread::sleep(Duration::from_secs(2));
    let quiet = asked.load(Ordering::SeqCst) - before;
    let before = asked.load(Ordering::SeqCst);
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(2) {
        source.room_comes_back();
        thread::sleep(Duration::from_millis(5));
    }
    let asks = asked.load(Ordering::SeqCst) - before;
    eprintln!(
        "virtax-room-storm: {quiet} asks in 2 s with no room back, {asks} with room back every 5 ms, {LAYERS} layers"
    );
    // At most one try for room in 50 ms a layer, each a grant and a loan
    // asked: 80 in 2 s, a few more for the tries already due when the
    // stream began.
    assert!(
        asks <= LAYERS * 84,
        "{asks} grants asked in 2 s by {LAYERS} waiting layers, room coming back every 5 ms ({quiet} with none)"
    );
    assert!(
        asks >= LAYERS * 10,
        "{asks} grants asked in 2 s: room coming back asks again ({quiet} with none)"
    );
    assert!(
        writing.iter().all(|thread| !thread.is_finished()),
        "the writes wait"
    );
    hand_back(&place, usize::MAX);
    let layers: Vec<String> = (0..LAYERS).map(|index| format!("v{index}-0")).collect();
    let layers: Vec<&str> = layers.iter().map(String::as_str).collect();
    within_a_minute(
        &place,
        "the writes once room came",
        &source,
        &layers,
        move || {
            for thread in writing {
                thread.join().expect("a write");
            }
        },
    );
}

/// A push that failed for want of a segment waits to try again; room that
/// comes back from outside ends the wait at once.
#[test]
fn a_push_waiting_to_try_again_goes_on_when_room_comes_back() {
    let place = Place::small();
    let source = place.worker("worker-0");
    let since = source.rooms_back();
    let waiting = {
        let source = Arc::clone(&source);
        thread::spawn(move || {
            let started = Instant::now();
            let answer = source.pause_for_room(since, Duration::from_secs(5));
            (answer, started.elapsed())
        })
    };
    thread::sleep(Duration::from_millis(100));
    source.room_comes_back();
    let ((stopped, room_back), took) = waiting.join().expect("the wait");
    assert!(!stopped && room_back, "the wait ends for room come back");
    assert!(
        took < Duration::from_millis(200),
        "the wait ends at once once room comes back: {took:?}"
    );
    // Room back at once ends the wait no sooner than 50 ms: however often it
    // comes back, one ask in 50 ms at the most.
    // Counted from before the try the pause follows: however late the
    // pause itself begins, room back since then ends it.
    let since = source.rooms_back();
    let waiting = {
        let source = Arc::clone(&source);
        thread::spawn(move || {
            let started = Instant::now();
            let answer = source.pause_for_room(since, Duration::from_secs(5));
            (answer, started.elapsed())
        })
    };
    thread::sleep(Duration::from_millis(5));
    source.room_comes_back();
    let ((_, room_back), took) = waiting.join().expect("the wait");
    assert!(
        room_back && took >= Duration::from_millis(50) && took < Duration::from_millis(150),
        "room back at once ends the wait at 50 ms: {took:?}"
    );
    // Room back between a failed try and its pause: the pause ends for it
    // at once, as if it had begun before.
    let since = source.rooms_back();
    source.room_comes_back();
    let started = Instant::now();
    let (stopped, room_back) = source.pause_for_room(since, Duration::from_secs(5));
    assert!(!stopped && room_back, "room back before the pause ends it");
    assert!(
        started.elapsed() < Duration::from_millis(150),
        "at once, not its whole wait: {:?}",
        started.elapsed()
    );
    let started = Instant::now();
    let (stopped, room_back) =
        source.pause_for_room(source.rooms_back(), Duration::from_millis(100));
    assert!(!stopped && !room_back);
    assert!(
        started.elapsed() >= Duration::from_millis(100),
        "else it waits its time"
    );
    let _ = source.stop();
}

/// Many pushes pause at a full pool, each waiting to try again: they sleep
/// until room comes back or their time is up, and wake for nothing else.
#[test]
fn pauses_for_room_wake_only_when_room_comes_back_or_their_time_is_up() {
    const PAUSES: u64 = 64;
    let place = Place::small();
    let source = place.worker("worker-0");
    let pausing: Vec<_> = (0..PAUSES)
        .map(|_| {
            let source = Arc::clone(&source);
            thread::spawn(move || {
                let started = Instant::now();
                let answer = source.pause_for_room(source.rooms_back(), Duration::from_secs(5));
                (answer, started.elapsed())
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(100));
    let before = source.room_pause_wakes();
    thread::sleep(Duration::from_millis(500));
    let quiet = source.room_pause_wakes() - before;
    source.room_comes_back();
    let mut longest = Duration::ZERO;
    for one in pausing {
        let ((stopped, room_back), took) = one.join().expect("a pause");
        assert!(!stopped && room_back, "each pause ends for room come back");
        longest = longest.max(took);
    }
    let woke = source.room_pause_wakes() - before;
    eprintln!(
        "virtax-pause-wakes: {quiet} wake-ups of {PAUSES} pauses in 500 ms with nothing come back, {woke} in all"
    );
    assert!(
        quiet <= PAUSES / 4,
        "{quiet} wake-ups of {PAUSES} pauses in 500 ms while nothing came back"
    );
    assert!(
        woke <= PAUSES * 3,
        "{woke} wake-ups of {PAUSES} pauses ended by one return of room"
    );
    assert!(
        longest < Duration::from_millis(900),
        "the pauses ended once room came back: the longest took {longest:?}"
    );
    let _ = source.stop();
}

/// A push that failed for an error of the pool, not for want of room,
/// keeps its backoff while room comes back elsewhere: it tries again no
/// sooner for it.
#[test]
fn a_push_failing_for_the_pools_error_keeps_its_backoff_as_room_comes_back() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let source = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = source.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(8 * MIB);
    scribble(&mut model, &disk, 87, 12);
    disk.flush().expect("a flush");
    let since = Instant::now();
    while gated.holds() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(180),
            "the push waits on the pool"
        );
        thread::sleep(Duration::from_millis(10));
    }
    gated.fail();
    // The backoff run up past a second.
    thread::sleep(Duration::from_millis(2500));
    let quiet_from = gated.refused.load(Ordering::SeqCst);
    thread::sleep(Duration::from_secs(3));
    let quiet = gated.refused.load(Ordering::SeqCst) - quiet_from;
    let from = gated.refused.load(Ordering::SeqCst);
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        source.room_comes_back();
        thread::sleep(Duration::from_millis(5));
    }
    let tried = gated.refused.load(Ordering::SeqCst) - from;
    eprintln!(
        "virtax-io-backoff: {quiet} writes refused in 3 s with no room back, {tried} with room back every 5 ms"
    );
    assert!(
        tried <= quiet.max(1) * 3 + 4,
        "{tried} writes tried in 3 s as room came back, {quiet} in 3 s with none: the backoff is kept"
    );
    drop(disk);
    let _ = source.stop_within(Duration::from_secs(1));
}

/// What `writer` writes the `turn`th time in `round`: each sector says so.
fn turn_of(round: u64, writer: u64, turn: u64, len: usize) -> Vec<u8> {
    let name = format!("round {round:>4} writer {writer:>2} turn {turn}");
    let mut sector = vec![0u8; 512];
    sector[..name.len()].copy_from_slice(name.as_bytes());
    sector.repeat(len / 512)
}

/// Small writes of one disk wait together for room at a pool that has none,
/// each writer writing its own place again once its write before was
/// answered. Once room comes, every place reads as the newest answered
/// write of it: a write is appended once, and never after a newer one.
#[test]
fn small_writes_waiting_together_for_room_read_back_as_the_newest_answered() {
    const WRITERS: u64 = 8;
    const EACH: usize = 64 << 10;
    const ROUNDS: u64 = 20;
    let place = short_place(96);
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&VolumeName::from("v")).expect("warm");
    let _watch = watch(
        "small writes waiting together",
        WATCHED,
        &place,
        &[(&source, "v-0")],
    );
    let pad_at = 4 * MIB;
    let mut older = Vec::new();
    for round in 0..ROUNDS {
        // The log a little short of its segment's end, so the writes need
        // the next one, which the pool has no room for.
        let end = stats(&source, "v-0").end;
        let left = SEGMENT - end % SEGMENT;
        if left > 128 << 10 {
            let pad = ((left - (128 << 10)) / 512 * 512).min(4 * MIB - 512);
            disk.write(pad_at, &vec![round as u8 + 1; pad as usize])
                .expect("a pad");
        }
        fill_to(&place, 0);
        let start = std::sync::Barrier::new(WRITERS as usize);
        thread::scope(|scope| {
            for writer in 0..WRITERS {
                let (disk, start) = (&disk, &start);
                scope.spawn(move || {
                    start.wait();
                    for turn in 1..=3 {
                        disk.write(writer * EACH as u64, &turn_of(round, writer, turn, EACH))
                            .expect("a write");
                    }
                });
            }
            thread::sleep(Duration::from_millis(300));
            hand_back(&place, usize::MAX);
        });
        for writer in 0..WRITERS {
            let mut read = vec![0; EACH];
            disk.read(writer * EACH as u64, &mut read).expect("a read");
            if read != turn_of(round, writer, 3, EACH) {
                let said = read.split(|byte| *byte == 0).next().unwrap_or_default();
                older.push(format!(
                    "round {round}, writer {writer}: reads \"{}\"",
                    String::from_utf8_lossy(said)
                ));
            }
        }
    }
    eprintln!(
        "virtax-newest: {} of {} places read an older write than the newest answered",
        older.len(),
        ROUNDS * WRITERS
    );
    assert!(
        older.is_empty(),
        "places that read an older write than the newest answered:\n{}",
        older.join("\n")
    );
    let _ = source.stop();
}

/// A pool that holds nothing but one disk, written over and over (16 of its
/// 24 segments, and no reserve): what is written over comes free by itself,
/// and the writes go on. Whatever the layer needs to give room back (its
/// checkpoints' places) it holds before it takes room for anything else.
#[test]
fn a_pool_full_of_what_was_written_over_comes_free_by_itself() {
    let segment = virtax_storage::engine::SEGMENT;
    let place = Place::new(24 * segment, segment, virtax_storage::engine::CHUNK);
    let size = 16 * segment;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let done = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let disk = Arc::clone(&disk);
        let done = Arc::clone(&done);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let piece = pattern(14, MIB as usize);
            let mut at = 0u64;
            while !stop.load(Ordering::Acquire) {
                disk.write((at * MIB) % size, &piece).expect("a write");
                at += 1;
                done.store(at, Ordering::Release);
            }
        })
    };
    let began = Instant::now();
    let (mut seen, mut since) = (0u64, Instant::now());
    while !writer.is_finished() {
        if began.elapsed() >= Duration::from_secs(180) {
            stop.store(true, Ordering::Release);
        }
        let now = done.load(Ordering::Acquire);
        if now != seen {
            (seen, since) = (now, Instant::now());
        }
        if since.elapsed() >= Duration::from_secs(180) {
            let free = free(&place);
            let stats = stats(&engine, "v-0");
            let traced = engine.traced(&LayerName::from("v-0"));
            eprintln!("its last decisions about room:\n{}", traced.join("\n"));
            // Left as they are: the writer still waits in them.
            std::mem::forget(disk);
            std::mem::forget(engine);
            panic!(
                "the writes go on: none for 30 s after {seen}, the pool's free {free}: {stats:?}"
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
    writer.join().expect("the writer");
    eprintln!("written over: {seen} writes of 1 MiB in 20 s");
    drop(disk);
    let _ = engine.stop();
}

/// A pool volume that, once armed, lets one segment's header be written and
/// then refuses the next `refusals` header writes (a write at a segment's
/// start) of the places a loan comes from, as a pool that turns away writes for a while; the header write
/// after those waits until let go of, so a test sees the layer as the
/// refusal left it.
struct HeadersRefused {
    pool: Arc<dyn PoolIo>,
    armed: AtomicBool,
    passed: AtomicU64,
    refusals: u64,
    refused: AtomicU64,
    /// The places a loan comes from: those free once the pool is filled to
    /// the reserve. Only their headers are let pass or refused.
    reserve: Mutex<BTreeSet<u64>>,
    holding: AtomicBool,
    waiting: AtomicBool,
}

impl HeadersRefused {
    fn refuses(&self, at: u64) -> bool {
        if !at.is_multiple_of(SEGMENT) {
            return false;
        }
        if self.holding.load(Ordering::SeqCst) {
            self.waiting.store(true, Ordering::SeqCst);
            while self.holding.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(5));
            }
            return false;
        }
        if !self.armed.load(Ordering::SeqCst)
            || !self.reserve.lock().expect("reserve").contains(&at)
        {
            return false;
        }
        if self.passed.fetch_add(1, Ordering::SeqCst) == 0 {
            return false;
        }
        let refused = self.refused.fetch_add(1, Ordering::SeqCst) + 1;
        if refused >= self.refusals {
            self.armed.store(false, Ordering::SeqCst);
            self.holding.store(true, Ordering::SeqCst);
        }
        true
    }
}

impl through::Through for HeadersRefused {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if self.refuses(at) {
            return Err(PoolFailure(String::from("the pool refuses a header")));
        }
        self.pool.write(at, data)
    }
}

through!(HeadersRefused);

/// The ordinals and the count lent of each loan `traced` says, in order.
fn loans(traced: &[String]) -> Vec<(String, usize)> {
    traced
        .iter()
        .filter_map(|line| {
            let (_, rest) = line.split_once("lend [")?;
            let (ordinals, rest) = rest.split_once(']')?;
            let (_, lent) = rest.rsplit_once("lent ")?;
            Some((ordinals.to_owned(), lent.trim().parse().ok()?))
        })
        .collect()
}

/// A layer lent its tail at a pool turned short in one step, whose pool
/// refuses the header of one of the lent segments every time it is written,
/// after the one before it was made: a loan is all or none, so once the
/// refusal is met the layer owes nothing and holds none of the loan's
/// places, the next loan is of the whole tail again and lands whole, and
/// once the layer has pushed and repaid what it borrowed the reserve is
/// whole again.
fn a_loan_with_a_refused_header(attempt: u32) -> bool {
    let place = short_place(32);
    let volume = VolumeName::from("v");
    let live = LayerName::from("v-0");
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let refusing = Arc::new(HeadersRefused {
        pool: place.base(),
        armed: AtomicBool::new(false),
        passed: AtomicU64::new(0),
        refusals: 4,
        refused: AtomicU64::new(0),
        reserve: Mutex::new(BTreeSet::new()),
        holding: AtomicBool::new(false),
        waiting: AtomicBool::new(false),
    });
    let held = Arc::new(WritesHeld::new(Arc::clone(&refusing) as Arc<dyn PoolIo>));
    held.let_go();
    let source = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "a loan with a refused header",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    let mut model = Model::new(DISK);
    for round in 0..12u64 {
        model.write(&disk, 0, &pattern(round + 1, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    both_slots_placed_and_all_pushed(&source);
    held.hold();
    for round in 0..5u64 {
        model.write(&disk, 0, &pattern(round + 50, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    fill_to(&place, KEPT);
    let loans_before = loans(&source.traced(&live)).len();
    *refusing.reserve.lock().expect("reserve") = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|segment| segment.usage == Use::Free)
        .map(|segment| segment.at)
        .collect();
    refusing.armed.store(true, Ordering::SeqCst);
    held.let_go();
    let since = Instant::now();
    while !refusing.waiting.load(Ordering::SeqCst) {
        if since.elapsed() > Duration::from_secs(120) {
            refusing.armed.store(false, Ordering::SeqCst);
            refusing.holding.store(false, Ordering::SeqCst);
            hand_back(&place, usize::MAX);
            assert!(
                source.settle(Duration::from_secs(60)),
                "an attempt never refused settles once its pool is not short: {:?}",
                stats(&source, "v-0")
            );
            return false;
        }
        fill_to(&place, KEPT);
        thread::sleep(Duration::from_millis(1));
    }
    // The layer as the refusal left it, the next header write waiting: the
    // loan the refusal met, and the one asked for after it, if that is what
    // waits.
    let lent_since: Vec<(String, usize)> = loans(&source.traced(&live))
        .into_iter()
        .skip(loans_before)
        .collect();
    let after = stats(&source, "v-0");
    let log_places: Vec<u32> = source
        .log_places(&live)
        .into_iter()
        .map(|(ordinal, _, _)| ordinal)
        .collect();
    refusing.holding.store(false, Ordering::SeqCst);
    let Some((ordinals, lent)) = lent_since
        .first()
        .cloned()
        .filter(|(ordinals, _)| ordinals.contains(','))
    else {
        // A loan of one segment has no rest: the attempt counts only when a
        // loan of more than one met the refusal.
        settle(&source);
        let _ = repaid(&source, "v-0");
        eprintln!("attempt {attempt}: the loan that met the refusal was of one segment; again");
        return false;
    };
    let wanted: Vec<u32> = ordinals
        .split(", ")
        .map(|ordinal| ordinal.parse().expect("an ordinal"))
        .collect();
    let held_of_the_loan: Vec<&u32> = log_places
        .iter()
        .filter(|ordinal| wanted.contains(ordinal))
        .collect();
    // The next loan, once the pool takes headers again.
    let since = Instant::now();
    let next = loop {
        if let Some(next) = loans(&source.traced(&live)).get(loans_before + 1).cloned() {
            break next;
        }
        assert!(
            since.elapsed() < Duration::from_secs(120),
            "a loan is asked for again once the pool takes headers again: {:?}",
            stats(&source, "v-0")
        );
        fill_to(&place, KEPT);
        thread::sleep(Duration::from_millis(5));
    };
    settle(&source);
    let now = repaid(&source, "v-0");
    let owes_nothing = after.owed == 0;
    let holds_none = held_of_the_loan.is_empty();
    let next_whole = next == (ordinals.clone(), wanted.len());
    assert!(
        owes_nothing && holds_none && next_whole,
        "after the refused loan of [{ordinals}] (lent {lent}): owes nothing {owes_nothing} (owed {}), holds none of its places {holds_none} (it holds {held_of_the_loan:?} of them), the next loan is the whole loan again {next_whole} ({next:?})",
        after.owed
    );
    assert!(
        wanted.iter().all(|ordinal| source
            .log_places(&live)
            .iter()
            .any(|(placed, _, _)| placed == ordinal)
            || stats(&source, "v-0").given_back.contains(ordinal)),
        "the next loan lands whole: {:?}",
        source.log_places(&live)
    );
    assert_eq!(now.pushed, now.end, "everything written is pushed: {now:?}");
    assert_eq!(now.owed, 0, "all it borrowed is given back: {now:?}");
    model.check(&disk);
    assert!(
        reserve_whole(&place),
        "the reserve is whole again: {} free of {KEPT} kept, v-0 holds {} places in the record; {now:?}",
        free(&place),
        held_places(&place, "v-0"),
    );
    true
}

#[test]
fn a_loan_one_of_whose_headers_the_pool_refuses_leaves_none_of_its_places_held() {
    for attempt in 0..10 {
        if a_loan_with_a_refused_header(attempt) {
            return;
        }
    }
    panic!("no loan of more than one segment met the refusal in ten attempts");
}
