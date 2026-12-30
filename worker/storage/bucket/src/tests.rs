use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::*;

const MIB: u64 = 1 << 20;
const SEGMENT: u64 = 64 * MIB;

fn pool(objects: &Arc<MemoryObjects>) -> BucketPool {
    BucketPool::new(
        Arc::new(Arc::clone(objects)),
        Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT),
    )
}

/// A holder by whom this worker still holds every place: what the bucket
/// has of a segment's life before is written over on its tag.
fn holding() -> crate::Holds {
    Arc::new(|_| crate::Holding::Holds)
}

/// Where two runs of bytes first differ, if they do.
fn differs(left: &[u8], right: &[u8]) -> Option<(usize, u8, u8)> {
    if left.len() != right.len() {
        return Some((usize::MAX, 0, 0));
    }
    left.iter()
        .zip(right)
        .position(|(a, b)| a != b)
        .map(|at| (at, left[at], right[at]))
}

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|at| seed.wrapping_add((at % 251) as u8))
        .collect()
}

#[test]
fn a_place_is_a_piece_of_its_segment_and_reads_back_across_pieces() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    assert_eq!(pool.key(0), "cluster/pool-a/00000000/00");
    assert_eq!(pool.key(17), "cluster/pool-a/00000001/01");
    let at = SEGMENT + 4 * MIB - 4096;
    let written = pattern(3, 8192);
    pool.write(at, &written).unwrap();
    let mut read = vec![0; 8192];
    pool.read(at, &mut read).unwrap();
    assert_eq!(
        differs(&read, &written),
        None,
        "what is written reads back before any flush"
    );
    pool.flush().unwrap();
    assert_eq!(
        objects.keys(),
        vec!["cluster/pool-a/00000001/00", "cluster/pool-a/00000001/01"]
    );
    let fresh = self::pool(&objects);
    let mut again = vec![0; 8192];
    fresh.read(at, &mut again).unwrap();
    assert_eq!(
        differs(&again, &written),
        None,
        "another worker reads what the bucket has"
    );
    let mut never = vec![1; 4096];
    fresh.read(3 * SEGMENT, &mut never).unwrap();
    assert!(
        never.iter().all(|byte| *byte == 0),
        "a piece never written reads as zeroes"
    );
}

#[test]
fn a_full_piece_is_put_at_once_and_a_tail_only_at_a_flush() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(0, &pattern(1, 4 * MIB as usize)).unwrap();
    pool.write(4 * MIB, &pattern(2, 4096)).unwrap();
    let waited = Instant::now();
    while objects.piece("cluster/pool-a/00000000/00").is_none() {
        assert!(
            waited.elapsed() < Duration::from_secs(5),
            "a full piece is put"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        objects.piece("cluster/pool-a/00000000/01").is_none(),
        "a tail waits for a flush"
    );
    pool.flush().unwrap();
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000000/01")
            .map(|tail| tail.len()),
        Some(4096),
        "a tail is put as far as written"
    );
}

#[test]
fn a_tail_written_again_grows_and_is_fenced_once_another_worker_writes_it() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 4096)).unwrap();
    pool.flush().unwrap();
    let tail = objects.piece("cluster/pool-a/00000000/00").unwrap();
    assert_eq!(tail.len(), 8192);
    assert_eq!(&tail[4096..], &pattern(2, 4096)[..]);

    let other = self::pool(&objects);
    other.write(8192, &pattern(9, 4096)).unwrap();
    other.flush().unwrap();
    pool.write(8192, &pattern(3, 4096)).unwrap();
    let fenced = pool
        .flush()
        .expect_err("the tail is not this worker's writing any more");
    assert!(fenced.0.contains("another worker wrote it"), "{fenced}");
    assert_eq!(
        &objects.piece("cluster/pool-a/00000000/00").unwrap()[8192..],
        &pattern(9, 4096)[..],
        "the other worker's writing stands"
    );
}

fn appending_pool(objects: Arc<dyn Objects>) -> BucketPool {
    BucketPool::new(
        objects,
        Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT),
    )
}

const TAIL: &str = "cluster/pool-a/00000000/00";

#[test]
fn a_tail_grown_is_appended_to_where_the_store_appends() {
    let objects = Arc::new(MemoryObjects::appending());
    let pool = appending_pool(Arc::new(Arc::clone(&objects)));
    let mut expected = Vec::new();
    for seed in 1..=3 {
        let bytes = pattern(seed, 4096);
        pool.write(expected.len() as u64, &bytes).unwrap();
        pool.flush().unwrap();
        expected.extend_from_slice(&bytes);
    }
    assert_eq!(
        objects.appended(),
        2,
        "the first writing whole, the two after appended"
    );
    assert_eq!(differs(&objects.piece(TAIL).unwrap(), &expected), None);
}

#[test]
fn a_tail_appended_to_is_fenced_once_another_worker_writes_it() {
    let objects = Arc::new(MemoryObjects::appending());
    let pool = appending_pool(Arc::new(Arc::clone(&objects)));
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 4096)).unwrap();
    pool.flush().unwrap();
    let other = appending_pool(Arc::new(Arc::clone(&objects)));
    other.write(8192, &pattern(9, 4096)).unwrap();
    other.flush().unwrap();
    pool.write(8192, &pattern(3, 4096)).unwrap();
    let fenced = pool
        .flush()
        .expect_err("the tail is not this worker's writing any more");
    assert!(fenced.0.contains("another worker wrote it"), "{fenced}");
    assert_eq!(&objects.piece(TAIL).unwrap()[8192..], &pattern(9, 4096)[..]);
}

#[test]
fn a_tail_written_below_what_the_bucket_has_is_put_whole() {
    let objects = Arc::new(MemoryObjects::appending());
    let pool = appending_pool(Arc::new(Arc::clone(&objects)));
    pool.write(0, &pattern(1, 8192)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 8192)).unwrap();
    pool.flush().unwrap();
    assert_eq!(
        objects.appended(),
        0,
        "bytes the bucket has were written again"
    );
    let mut expected = pattern(1, 4096);
    expected.extend_from_slice(&pattern(2, 8192));
    assert_eq!(differs(&objects.piece(TAIL).unwrap(), &expected), None);
}

/// A store that says it appends and then will not, as one whose object has
/// as many parts as it may.
struct Refusing(Arc<MemoryObjects>);

impl Objects for Refusing {
    fn read(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        by: Instant,
        done: crate::objects::ReadAnswer,
    ) {
        self.0.read(key, from, into, by, done);
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: crate::objects::Tried,
        shape: crate::objects::Shape,
        by: Instant,
        done: crate::objects::WriteAnswer,
    ) {
        self.0.write(key, data, condition, tried, shape, by, done);
    }

    fn delete(
        &self,
        key: &str,
        tag: Option<ETag>,
        by: Instant,
        done: crate::objects::DeleteAnswer,
    ) {
        self.0.delete(key, tag, by, done);
    }

    fn appends(&self) -> bool {
        true
    }
}

#[test]
fn an_append_the_store_will_not_take_is_put_whole_and_fails_nothing() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = appending_pool(Arc::new(Refusing(Arc::clone(&objects))));
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 4096)).unwrap();
    pool.flush().expect("the whole piece is put in its place");
    let mut expected = pattern(1, 4096);
    expected.extend_from_slice(&pattern(2, 4096));
    assert_eq!(differs(&objects.piece(TAIL).unwrap(), &expected), None);
}

#[test]
fn a_worker_started_again_goes_on_from_the_tail_the_bucket_has() {
    let objects = Arc::new(MemoryObjects::default());
    let first = pool(&objects);
    first.write(0, &pattern(1, 12288)).unwrap();
    first.flush().unwrap();
    drop(first);
    let again = pool(&objects);
    again.write(12288, &pattern(2, 4096)).unwrap();
    again.flush().unwrap();
    let tail = objects.piece("cluster/pool-a/00000000/00").unwrap();
    assert_eq!(
        &tail[..12288],
        &pattern(1, 12288)[..],
        "what was there stays"
    );
    assert_eq!(&tail[12288..], &pattern(2, 4096)[..]);
}

#[test]
fn a_store_that_keeps_the_conditions_is_served_and_one_that_does_not_is_refused() {
    let keeps = MemoryObjects::default();
    assert_eq!(
        probe(&keeps, "p"),
        Ok(Probed {
            conditional: true,
            tags: crate::Tags::PerWriting
        })
    );
    assert!(keeps.keys().is_empty(), "the probe leaves nothing");
    let ignores = MemoryObjects::without_conditions();
    let refused = probe(&ignores, "p").expect_err("no conditions: refused");
    assert!(
        refused
            .to_string()
            .contains("the store takes no conditional writes"),
        "{refused}"
    );
    let refusing = MemoryObjects::refusing_every_if_match();
    assert!(
        matches!(
            probe(&refusing, "p"),
            Err(crate::Refusal::NoConditions { right: true, .. })
        ),
        "a store that refuses even a right If-Match is refused"
    );
}

#[test]
fn a_store_slower_than_the_volumes_patience_fails_what_waits_on_it() {
    let objects = Arc::new(MemoryObjects::with_latency(Duration::from_millis(300)));
    let mut settings = Settings::new("p", SEGMENT, SEGMENT);
    settings.request = Duration::from_millis(100);
    settings.patience = Duration::from_millis(500);
    let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    let mut read = vec![0; 4096];
    let failed = pool.read(0, &mut read).expect_err("never answered in time");
    assert!(failed.0.contains("did not answer in time"), "{failed}");
    assert!(objects.requests() > 1, "asked again within its patience");
}

#[test]
fn a_store_with_latency_is_waited_for_and_reads_in_parallel() {
    let latency = Duration::from_millis(200);
    let objects = Arc::new(MemoryObjects::with_latency(latency));
    let pool = pool(&objects);
    pool.write(0, &pattern(5, 16 * MIB as usize)).unwrap();
    pool.flush().unwrap();
    let fresh = self::pool(&objects);
    let (sent, came) = std::sync::mpsc::channel();
    let started = Instant::now();
    for piece in 0..4u64 {
        let sent = sent.clone();
        fresh.read_then(
            piece * 4 * MIB,
            (4 * MIB) as usize,
            Box::new(move |read| {
                let _ = sent.send(read.map(|bytes| bytes.len()));
            }),
        );
    }
    for _ in 0..4 {
        assert_eq!(came.recv().unwrap(), Ok((4 * MIB) as usize));
    }
    // One after another they would take four latencies; at once, one, and
    // twice that leaves room for a loaded machine.
    assert!(
        started.elapsed() < 2 * latency,
        "four reads in flight at once take one latency, not four: {:?}",
        started.elapsed()
    );
}

#[test]
fn a_segment_given_back_keeps_its_pieces_for_whoever_reads_it_still() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    let written = pattern(4, (5 * MIB) as usize);
    pool.write(SEGMENT, &written).unwrap();
    pool.write(0, &pattern(5, 4096)).unwrap();
    pool.flush().unwrap();
    assert_eq!(objects.keys().len(), 3);
    let requests = objects.requests();
    pool.give_back(SEGMENT, SEGMENT).unwrap();
    assert_eq!(
        objects.requests(),
        requests,
        "nothing deleted, nothing asked"
    );
    assert_eq!(objects.keys().len(), 3, "the pieces stay in the bucket");
    let follower = self::pool(&objects);
    let mut read = vec![0; 8192];
    follower.read(SEGMENT + 4 * MIB, &mut read).unwrap();
    assert_eq!(
        differs(&read, &written[4 * MIB as usize..4 * MIB as usize + 8192]),
        None,
        "one that has not learned of the give-back reads it as it was"
    );
}

#[test]
fn a_segment_given_back_is_deleted_when_ordered_and_reads_as_nothing_after() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(SEGMENT, &pattern(4, (5 * MIB) as usize))
        .unwrap();
    pool.write(0, &pattern(5, 4096)).unwrap();
    pool.flush().unwrap();
    assert!(pool.give_back(SEGMENT, SEGMENT).unwrap());
    assert_eq!(pool.delete(SEGMENT, SEGMENT, None), Ok(true));
    assert_eq!(
        objects.keys(),
        vec!["cluster/pool-a/00000000/00"],
        "only the segment ordered deleted is let go of"
    );
    let mut read = vec![1; 8192];
    self::pool(&objects)
        .read(SEGMENT + 4 * MIB, &mut read)
        .unwrap();
    assert!(read.iter().all(|byte| *byte == 0), "it reads as nothing");
}

#[test]
fn a_segment_written_since_it_was_given_back_is_never_deleted() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(SEGMENT, &pattern(4, (4 * MIB) as usize))
        .unwrap();
    pool.flush().unwrap();
    assert!(pool.give_back(SEGMENT, SEGMENT).unwrap());
    let written = pattern(6, (4 * MIB) as usize);
    pool.write(SEGMENT, &written).unwrap();
    pool.flush().unwrap();
    let requests = objects.requests();
    assert_eq!(pool.delete(SEGMENT, SEGMENT, None), Ok(false));
    assert_eq!(objects.requests(), requests, "nothing asked");
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000001/00").unwrap(),
            &written
        ),
        None,
        "what was written since stays"
    );
}

#[test]
fn a_write_into_a_segment_being_deleted_reads_nothing_of_it_and_is_put_after_the_delete() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(SEGMENT, &pattern(4, (4 * MIB + 8192) as usize))
        .unwrap();
    pool.flush().unwrap();
    assert!(pool.give_back(SEGMENT, SEGMENT).unwrap());
    let asked = objects.requests();
    objects.hold_answers();
    let deleting = {
        let pool = pool.clone();
        std::thread::spawn(move || pool.delete(SEGMENT, SEGMENT, None))
    };
    let waited = Instant::now();
    while objects.requests() < asked + 16 {
        assert!(
            waited.elapsed() < Duration::from_secs(5),
            "every piece is asked deleted"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let gets = objects.gets();
    let tail = pattern(7, 4096);
    pool.write(SEGMENT + 4 * MIB, &tail).unwrap();
    assert_eq!(objects.gets(), gets, "the piece being deleted is not read");
    let full = pattern(8, (4 * MIB) as usize);
    let (sent, came) = std::sync::mpsc::channel();
    pool.write_then(
        SEGMENT,
        &full,
        Box::new(move |written| {
            let _ = sent.send(written);
        }),
    );
    assert!(
        came.recv_timeout(Duration::from_millis(200)).is_err(),
        "a full piece is not put while the delete is on its way"
    );
    assert_ne!(
        objects.piece("cluster/pool-a/00000001/00").as_deref(),
        Some(&full[..]),
        "nothing put yet"
    );
    objects.release_answers();
    assert_eq!(deleting.join().unwrap(), Ok(true));
    assert_eq!(
        came.recv_timeout(Duration::from_secs(5)),
        Ok(Ok(())),
        "put once deleted"
    );
    pool.flush().unwrap();
    assert_eq!(
        differs(&objects.piece("cluster/pool-a/00000001/00").unwrap(), &full),
        None
    );
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000001/01")
            .map(|piece| piece.to_vec()),
        Some(tail),
        "the tail holds only what was written after"
    );
}

#[test]
fn a_delete_the_store_does_not_take_is_said_once_its_patience_is_spent() {
    let objects = Arc::new(MemoryObjects::default());
    let mut settings = Settings::new("p", SEGMENT, SEGMENT);
    settings.patience = Duration::from_millis(300);
    let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    objects.set_broken(true);
    let failed = pool
        .delete(0, SEGMENT, None)
        .expect_err("the store is broken");
    assert!(failed.0.contains("did not delete 16 of 16"), "{failed}");
    objects.set_broken(false);
    assert_eq!(
        pool.delete(0, SEGMENT, None),
        Ok(true),
        "asked again later, done"
    );
}

#[test]
fn a_give_back_forgets_the_tail_it_held_and_answers_its_waiting_writes() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 4096)).unwrap();
    pool.give_back(0, SEGMENT).unwrap();
    pool.flush().unwrap();
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000000/00")
            .map(|tail| tail.len()),
        Some(4096),
        "what it held of the segment given back is not put after"
    );
}

#[test]
fn a_tail_grown_by_less_than_a_block_is_written_whole_not_appended() {
    let objects = Arc::new(MemoryObjects::appending());
    let pool = appending_pool(Arc::new(Arc::clone(&objects)));
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 512)).unwrap();
    pool.flush().unwrap();
    assert_eq!(objects.appended(), 0, "less than a block is not appended");
    assert_eq!(objects.piece(TAIL).unwrap().len(), 4096 + 512);
}

#[test]
fn a_piece_grown_a_block_at_a_time_stays_well_within_the_stores_parts() {
    let objects = Arc::new(MemoryObjects::appending());
    let pool = appending_pool(Arc::new(Arc::clone(&objects)));
    let blocks = PIECE / 4096;
    for block in 0..blocks {
        pool.write(block * 4096, &pattern(block as u8, 4096))
            .unwrap();
        pool.flush().unwrap();
    }
    assert_eq!(
        objects.appended(),
        blocks - 1,
        "the first writing whole, every block after appended"
    );
    assert!(objects.appended() < 10_000);
    assert_eq!(objects.piece(TAIL).unwrap().len() as u64, PIECE);
}

#[test]
fn a_write_that_fills_a_piece_is_answered_when_its_put_is_and_one_that_does_not_at_once() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    // The piece held here first: a write into a piece not held reads it
    // from the bucket before it merges into it.
    pool.write(0, &pattern(1, 4096)).unwrap();
    // From here the store does what it is asked and holds every answer: a
    // write answered meanwhile waited for none of them.
    objects.hold_answers();
    let (sent, came) = std::sync::mpsc::channel();
    let answer = |sent: std::sync::mpsc::Sender<&'static str>, name| {
        Box::new(move |written: Result<(), BucketError>| {
            written.unwrap();
            let _ = sent.send(name);
        }) as crate::pool::WriteThen
    };
    pool.write_then(
        0,
        &pattern(1, (2 * MIB) as usize),
        answer(sent.clone(), "half"),
    );
    assert_eq!(
        came.recv_timeout(Duration::from_secs(30)),
        Ok("half"),
        "a piece not full: answered with every answer of the store held"
    );
    let asked = objects.requests();
    pool.write_then(
        2 * MIB,
        &pattern(2, (2 * MIB) as usize),
        answer(sent, "filled"),
    );
    // Once the piece's put is asked, and while its answer is held, the
    // write that filled it is not answered.
    let since = Instant::now();
    while objects.requests() == asked {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the full piece is put"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        came.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty),
        "the piece's put is answered first"
    );
    objects.release_answers();
    assert_eq!(
        came.recv_timeout(Duration::from_secs(30)),
        Ok("filled"),
        "answered once its put is"
    );
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000000/00")
            .map(|piece| piece.len() as u64),
        Some(4 * MIB)
    );
}

#[test]
fn a_full_piece_handed_to_its_put_reads_as_written_and_takes_a_write_after() {
    let objects = Arc::new(MemoryObjects::with_latency(Duration::from_millis(100)));
    let pool = pool(&objects);
    let written = pattern(3, (4 * MIB) as usize);
    let (sent, came) = std::sync::mpsc::channel();
    pool.write_then(
        0,
        &written,
        Box::new(move |done| {
            let _ = sent.send(done);
        }),
    );
    let mut read = vec![0; 8192];
    pool.read(4096, &mut read).unwrap();
    assert_eq!(
        differs(&read, &written[4096..4096 + 8192]),
        None,
        "read while its put is on its way"
    );
    came.recv().unwrap().unwrap();
    pool.write(0, &pattern(9, 4096)).unwrap();
    pool.flush().unwrap();
    let kept = objects.piece("cluster/pool-a/00000000/00").unwrap();
    assert_eq!(differs(&kept[..4096], &pattern(9, 4096)), None);
    assert_eq!(differs(&kept[4096..], &written[4096..]), None);
}

#[test]
fn a_bucket_says_it_wants_more_writes_in_flight_than_a_disk() {
    let pool = pool(&Arc::new(MemoryObjects::default()));
    assert_eq!(pool.writes_in_flight(), 256 << 20);
}

#[test]
fn a_give_back_in_a_life_before_lets_go_of_nothing_of_the_segments_life_since() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.held_by(holding());
    let given_in = pool.life(SEGMENT);
    // Granted again: a new life, written and not yet put.
    pool.fresh(SEGMENT, SEGMENT);
    assert_ne!(pool.life(SEGMENT), given_in);
    pool.write(SEGMENT + 4096, &pattern(1, 4096)).unwrap();
    assert_eq!(
        pool.give_back_in(SEGMENT, SEGMENT, given_in).unwrap(),
        None,
        "nothing of the life since is let go of"
    );
    pool.flush().unwrap();
    let kept = objects.piece("cluster/pool-a/00000001/00").unwrap();
    assert_eq!(differs(&kept[4096..8192], &pattern(1, 4096)), None);
    // Found as another layer's: a new life too.
    let now = pool.life(SEGMENT);
    pool.new_life(SEGMENT, SEGMENT);
    assert_eq!(pool.give_back_in(SEGMENT, SEGMENT, now).unwrap(), None);
    let current = pool.life(SEGMENT);
    assert_eq!(
        pool.give_back_in(SEGMENT, SEGMENT, current).unwrap(),
        Some(true)
    );
}

#[test]
fn a_first_write_into_a_fresh_segment_reads_nothing_from_the_bucket() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.held_by(holding());
    // What a delete did not reach, left in a segment granted again.
    objects.put_piece(
        "cluster/pool-a/00000001/00",
        bytes::Bytes::from(vec![7u8; 8192]),
    );
    pool.fresh(SEGMENT, SEGMENT);
    let asked = objects.requests();
    pool.write(SEGMENT + 4096, &pattern(1, 4096)).unwrap();
    assert_eq!(objects.requests(), asked, "nothing read before the write");
    pool.flush().unwrap();
    let kept = objects.piece("cluster/pool-a/00000001/00").unwrap();
    assert_eq!(kept.len(), 8192);
    assert!(
        kept[..4096].iter().all(|byte| *byte == 0),
        "what was left is written over"
    );
    // A piece this worker does not hold, that the bucket does, not fresh:
    // read first, and what it holds kept around the write.
    objects.put_piece(
        "cluster/pool-a/00000002/00",
        bytes::Bytes::from(vec![5u8; 12288]),
    );
    let asked = objects.gets();
    pool.write(2 * SEGMENT + 4096, &pattern(2, 4096)).unwrap();
    assert_eq!(objects.gets(), asked + 1, "a piece not fresh is read first");
    pool.flush().unwrap();
    let kept = objects.piece("cluster/pool-a/00000002/00").unwrap();
    assert!(kept[..4096].iter().all(|byte| *byte == 5));
    assert_eq!(differs(&kept[4096..8192], &pattern(2, 4096)), None);
    assert!(kept[8192..].iter().all(|byte| *byte == 5));
}

#[test]
fn past_a_layers_end_an_earlier_life_is_taken_as_none_only_where_a_growing_object_is_rewritten_held()
 {
    for (objects, held) in [
        (MemoryObjects::default(), false),
        (MemoryObjects::appending(), false),
        (MemoryObjects::appending_held(), true),
    ] {
        let objects = Arc::new(objects);
        let pool = pool(&objects);
        pool.held_by(holding());
        let piece = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT).piece;
        // An earlier life's piece, past the layer's end.
        objects.put_piece(
            "cluster/pool-a/00000001/01",
            bytes::Bytes::from(vec![7u8; 8192]),
        );
        pool.unwritten(SEGMENT + 4096, SEGMENT - 4096);
        let asked = objects.gets();
        pool.write(SEGMENT + piece, &pattern(1, 4096)).unwrap();
        pool.flush().unwrap();
        let kept = objects.piece("cluster/pool-a/00000001/01").unwrap();
        assert_eq!(differs(&kept[..4096], &pattern(1, 4096)), None);
        match held {
            true => assert_eq!(objects.gets(), asked, "nothing read before the write"),
            false => {
                assert_eq!(
                    objects.gets(),
                    asked + 1,
                    "filled from the bucket, as released"
                );
                assert!(
                    kept[4096..].iter().all(|byte| *byte == 7),
                    "the rest kept in place"
                );
            }
        }
    }
}

#[test]
fn a_put_the_store_took_but_answered_late_does_not_fence_the_pool() {
    let objects = Arc::new(MemoryObjects::default());
    let mut settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
    settings.patience = Duration::from_secs(10);
    let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    pool.write(4096, &pattern(2, 4096)).unwrap();
    // Taken, its answer lost: asked again on the first tag, it is refused
    // against its own writing.
    objects.take_and_answer_late(1);
    pool.flush().expect("its own writing does not fence it");
    pool.write(8192, &pattern(3, 4096)).unwrap();
    pool.flush().expect("it goes on from the tag it settled");
    let tail = objects.piece("cluster/pool-a/00000000/00").unwrap();
    assert_eq!(tail.len(), 12288);
    assert_eq!(differs(&tail[4096..8192], &pattern(2, 4096)), None);
    assert_eq!(differs(&tail[8192..], &pattern(3, 4096)), None);
}

#[test]
fn a_worker_started_again_is_refused_at_its_first_put_over_a_tail_changed_meanwhile() {
    let objects = Arc::new(MemoryObjects::default());
    let first = pool(&objects);
    first.write(0, &pattern(1, 4096)).unwrap();
    first.flush().unwrap();
    drop(first);
    let again = pool(&objects);
    again.write(4096, &pattern(2, 4096)).unwrap();
    let other = pool(&objects);
    other.write(4096, &pattern(9, 4096)).unwrap();
    other.flush().unwrap();
    let fenced = again
        .flush()
        .expect_err("the tail is no longer what it read");
    assert!(fenced.0.contains("another worker wrote it"), "{fenced}");
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000000/00").unwrap()[4096..],
            &pattern(9, 4096)
        ),
        None,
        "the other worker's writing stands"
    );
}

/// Writes `data` to `key` on `condition`, asked `tried`, and waits.
fn write_on(
    objects: &MemoryObjects,
    key: &str,
    data: &'static [u8],
    condition: Condition,
    tried: crate::objects::Tried,
) -> Result<ETag, Failure> {
    let (sent, came) = std::sync::mpsc::channel();
    objects.write(
        key,
        bytes::Bytes::from_static(data),
        condition,
        tried,
        crate::objects::Shape::Grows,
        Instant::now() + Duration::from_secs(5),
        Box::new(move |written| {
            let _ = sent.send(written);
        }),
    );
    came.recv().expect("answered")
}

#[test]
fn a_write_asked_again_after_an_answer_lost_is_taken_if_its_bytes_are_there() {
    use crate::objects::Tried;
    let objects = MemoryObjects::default();
    let first =
        write_on(&objects, "k", b"ours", Condition::IfAbsent, Tried::First).expect("written");
    assert_eq!(
        write_on(&objects, "k", b"ours", Condition::IfAbsent, Tried::First),
        Err(Failure::Refused),
        "asked for the first time, a writing there refuses it"
    );
    assert_eq!(
        write_on(&objects, "k", b"ours", Condition::IfAbsent, Tried::Again),
        Ok(first.clone()),
        "asked again, its own earlier try is taken, with its tag"
    );
    assert_eq!(
        write_on(&objects, "k", b"other", Condition::IfAbsent, Tried::Again),
        Err(Failure::Refused),
        "other bytes there are another writer's"
    );
}

#[test]
fn an_append_asked_again_after_an_answer_lost_is_taken_if_it_is_there() {
    use crate::objects::Tried;
    let objects = MemoryObjects::appending();
    let append = |offset: u64, data: &'static [u8], tried: Tried| {
        let (sent, came) = std::sync::mpsc::channel();
        objects.append(
            "k",
            offset,
            bytes::Bytes::from_static(data),
            Condition::Always,
            tried,
            Instant::now() + Duration::from_secs(5),
            Box::new(move |written| {
                let _ = sent.send(written);
            }),
        );
        came.recv().expect("answered")
    };
    append(0, b"abc", Tried::First).expect("created");
    let taken = append(3, b"def", Tried::First).expect("appended");
    assert_eq!(
        append(3, b"def", Tried::First),
        Err(Failure::Refused),
        "a wrong offset"
    );
    assert_eq!(
        append(3, b"def", Tried::Again),
        Ok(taken.clone()),
        "its own earlier try, taken"
    );
    assert_eq!(
        append(3, b"xyz", Tried::Again),
        Err(Failure::Refused),
        "other bytes there"
    );
    let grown = append(3, b"defgh", Tried::Again).expect("the rest appended");
    assert_ne!(grown, taken, "a new writing of it");
    assert_eq!(
        objects.get("k").as_deref(),
        Some(&b"abcdefgh"[..]),
        "its earlier try's bytes held once, the rest after them"
    );
    assert_eq!(
        append(3, b"dxxxxxxx", Tried::Again),
        Err(Failure::Refused),
        "a first byte that is there but others that are not"
    );
}

#[test]
fn a_piece_filled_again_while_its_put_is_on_its_way_is_put_again_without_a_flush() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.fresh(0, SEGMENT);
    let (sent, came) = std::sync::mpsc::channel();
    let answer = |seed: u8| {
        let sent = sent.clone();
        Box::new(move |written: Result<(), BucketError>| {
            let _ = sent.send((seed, written));
        }) as crate::pool::WriteThen
    };
    // The piece's first put is on its way, its answer held, when the piece
    // is written again whole.
    objects.hold_answers();
    pool.write_then(0, &pattern(1, (4 * MIB) as usize), answer(1));
    pool.write_then(0, &pattern(2, (4 * MIB) as usize), answer(2));
    assert!(
        came.recv_timeout(Duration::from_millis(100)).is_err(),
        "both wait"
    );
    objects.release_answers();
    let mut answered = Vec::new();
    for _ in 0..2 {
        let (seed, written) = came
            .recv_timeout(Duration::from_secs(5))
            .expect("each write is answered, no flush asked");
        written.unwrap();
        answered.push(seed);
    }
    assert_eq!(answered, [1, 2]);
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000000/00").unwrap(),
            &pattern(2, (4 * MIB) as usize)
        ),
        None,
        "the piece holds the second writing"
    );
}

#[test]
fn a_give_back_with_a_put_still_on_its_way_is_not_yet_and_is_once_it_lands() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.fresh(0, SEGMENT);
    objects.hold_answers();
    let (sent, came) = std::sync::mpsc::channel();
    pool.write_then(
        0,
        &pattern(1, (4 * MIB) as usize),
        Box::new(move |written| {
            let _ = sent.send(written);
        }),
    );
    assert_eq!(
        pool.give_back(0, SEGMENT),
        Ok(false),
        "its put is on its way"
    );
    objects.release_answers();
    came.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(
        pool.give_back(0, SEGMENT),
        Ok(true),
        "now it can be let go of"
    );
}
/// A worker that wrote a tail and keeps it, as it does to write it again
/// without reading it back, while another worker writes that tail (the
/// layer moved away): reading it, the first worker gets what the bucket
/// holds now, the other worker's writing, never its own old copy.
#[test]
fn a_tail_kept_after_its_put_is_read_from_the_bucket_once_another_worker_writes_it() {
    let objects = Arc::new(MemoryObjects::default());
    let first = pool(&objects);
    first.write(0, &pattern(1, 4096)).unwrap();
    first.flush().unwrap();
    let other = pool(&objects);
    other.write(4096, &pattern(2, 4096)).unwrap();
    other.flush().unwrap();
    let mut read = vec![0; 8192];
    first.read(0, &mut read).unwrap();
    assert_eq!(differs(&read[..4096], &pattern(1, 4096)), None);
    assert_eq!(
        differs(&read[4096..], &pattern(2, 4096)),
        None,
        "the other worker's writing, not this worker's old copy"
    );
}

/// A worker that let go of a layer (a switch) forgets its copy of the tail;
/// another worker writes that tail; the layer comes back: the first worker
/// writes it again on what the bucket holds now, not fenced, and the tail
/// holds the other worker's bytes with its own.
#[test]
fn a_worker_that_let_go_writes_a_tail_again_on_what_another_worker_wrote() {
    let objects = Arc::new(MemoryObjects::default());
    let first = pool(&objects);
    first.write(0, &pattern(1, 4096)).unwrap();
    first.flush().unwrap();
    first.forget(0, SEGMENT);
    let other = pool(&objects);
    other.write(4096, &pattern(2, 4096)).unwrap();
    other.flush().unwrap();
    first.write(8192, &pattern(3, 4096)).unwrap();
    first
        .flush()
        .expect("not fenced: it let go, and wrote on what is there");
    let tail = objects.piece("cluster/pool-a/00000000/00").unwrap();
    assert_eq!(differs(&tail[..4096], &pattern(1, 4096)), None);
    assert_eq!(
        differs(&tail[4096..8192], &pattern(2, 4096)),
        None,
        "the other worker's"
    );
    assert_eq!(differs(&tail[8192..], &pattern(3, 4096)), None);
}

#[test]
fn a_piece_let_go_between_its_holding_and_its_write_is_held_again() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.write(0, &pattern(1, 8192)).unwrap();
    pool.flush().unwrap();
    let letting_go = pool.clone();
    pool.between_ensure_and_write(move || letting_go.forget(0, SEGMENT));
    pool.write(8192, &pattern(2, 4096)).unwrap();
    pool.flush().unwrap();
    let tail = objects.piece("cluster/pool-a/00000000/00").unwrap();
    assert_eq!(
        differs(&tail[..8192], &pattern(1, 8192)),
        None,
        "what was there stays"
    );
    assert_eq!(
        differs(&tail[8192..], &pattern(2, 4096)),
        None,
        "the write is in"
    );
}

#[test]
fn a_fresh_piece_let_go_before_its_write_is_held_empty_again() {
    let objects = Arc::new(MemoryObjects::default());
    objects.put_piece(
        "cluster/pool-a/00000001/00",
        bytes::Bytes::from(pattern(7, 4 * MIB as usize)),
    );
    let pool = pool(&objects);
    pool.held_by(holding());
    pool.fresh(SEGMENT, SEGMENT);
    let letting_go = pool.clone();
    pool.between_ensure_and_write(move || letting_go.forget(SEGMENT, SEGMENT));
    let gets = objects.gets();
    pool.write(SEGMENT, &pattern(8, 4096)).unwrap();
    pool.flush().unwrap();
    assert_eq!(objects.gets(), gets, "nothing of the bucket is read");
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000001/00")
            .map(|piece| piece.len()),
        Some(4096),
        "only what was written"
    );
}

/// A segment given back, its pieces not deleted yet, and granted to a layer
/// again: the first write of its new life leaves nothing of its life before
/// readable, as the old header beside the new one would read as two of the
/// layer's same segment.
#[test]
fn a_segment_granted_again_before_its_delete_landed_reads_nothing_of_its_life_before() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.held_by(holding());
    let before = pattern(3, 282_624);
    pool.write(0, &before).unwrap();
    pool.flush().unwrap();
    assert!(pool.give_back(0, SEGMENT).unwrap());
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000000/00")
            .map(|piece| piece.len()),
        Some(282_624),
        "the life before is still in the bucket: no delete landed"
    );
    pool.fresh(0, SEGMENT);
    let header = pattern(9, 4096);
    pool.write(0, &header).unwrap();
    pool.flush().unwrap();
    let mut read = vec![1; 282_624];
    self::pool(&objects).read(0, &mut read).unwrap();
    assert_eq!(
        differs(&read[..4096], &header),
        None,
        "the new life's header"
    );
    assert!(
        read[4096..].iter().all(|byte| *byte == 0),
        "nothing of the life before is read past it"
    );
}

/// A worker that still holds a copy of a piece of a segment granted to it
/// again lets the copy go: the new life is written from nothing.
#[test]
fn a_copy_held_of_a_segments_life_before_is_let_go_when_it_is_granted_again() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.held_by(holding());
    pool.write(0, &pattern(3, 8192)).unwrap();
    pool.flush().unwrap();
    pool.fresh(0, SEGMENT);
    pool.write(0, &pattern(9, 4096)).unwrap();
    pool.flush().unwrap();
    assert_eq!(
        objects
            .piece("cluster/pool-a/00000000/00")
            .map(|piece| piece.len()),
        Some(4096),
        "only the new life's bytes"
    );
}

/// A worker granted a segment that lets its layer go before writing all of
/// it, while another worker writes the rest, continues what that worker
/// wrote when the layer comes back: what it let go of is not fresh any more.
#[test]
fn a_grant_let_go_of_is_continued_from_what_another_worker_wrote_when_it_comes_back() {
    let objects = Arc::new(MemoryObjects::default());
    let first = pool(&objects);
    first.fresh(0, SEGMENT);
    first.write(0, &pattern(1, 4096)).unwrap();
    first.flush().unwrap();
    first.forget(0, SEGMENT);
    let other = pool(&objects);
    let theirs = pattern(2, 8192);
    other.write(4 * MIB, &theirs).unwrap();
    other.flush().unwrap();
    first.write(4 * MIB + 8192, &pattern(3, 4096)).unwrap();
    first.flush().unwrap();
    let piece = objects.piece("cluster/pool-a/00000000/01").unwrap();
    assert_eq!(
        differs(&piece[..8192], &theirs),
        None,
        "the other worker's bytes stay"
    );
    assert_eq!(differs(&piece[8192..], &pattern(3, 4096)), None);
}

#[test]
fn a_pools_failed_answers_are_counted_by_kind() {
    let objects = Arc::new(MemoryObjects::default());
    let mut settings = Settings::new("p", SEGMENT, SEGMENT);
    settings.patience = Duration::from_millis(300);
    let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    assert_eq!(
        pool.counts(),
        crate::counted::Counts::default(),
        "nothing yet, and no client"
    );
    pool.write(0, &pattern(1, 4096)).unwrap();
    pool.flush().unwrap();
    objects.set_broken(true);
    let mut read = vec![0; 4096];
    pool.read(SEGMENT / 2, &mut read).expect_err("broken");
    objects.set_broken(false);
    let failed = pool.counts().failed;
    assert!(failed.gone >= 1, "{failed:?}");
    assert_eq!(
        (failed.late, failed.throttled, failed.refused, failed.denied),
        (0, 0, 0, 0)
    );
    objects.put_piece("p/00000000/00", bytes::Bytes::from(pattern(9, 4096)));
    pool.write(4096, &pattern(2, 4096)).unwrap();
    pool.flush().expect_err("another writing is there");
    assert_eq!(pool.counts().failed.refused, 1, "the fence's refusal");
}

/// A delete of a segment given back is answered late and lands later still,
/// after the delete asked again was taken: the write that waits for the
/// segment goes on only once the late delete has landed, and is not undone.
#[test]
fn a_delete_that_lands_late_does_not_undo_the_writing_after_it() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = self::pool(&objects);
    let piece = usize::try_from(PIECE).expect("fits");
    objects.put_piece(
        "cluster/pool-a/00000001/00",
        bytes::Bytes::from(pattern(9, piece)),
    );
    assert_eq!(pool.give_back(SEGMENT, SEGMENT), Ok(true));
    objects.land_late(1, Duration::from_millis(1500));
    let deleting = {
        let pool = pool.clone();
        std::thread::spawn(move || pool.delete(SEGMENT, SEGMENT, None))
    };
    std::thread::sleep(Duration::from_millis(100));
    // Written into while its delete is on its way: taken as empty, put once
    // the delete is done.
    pool.write(SEGMENT, &pattern(3, piece))
        .expect("written after the delete");
    assert_eq!(deleting.join().expect("deleted"), Ok(true));
    assert!(objects.wait_landed(Duration::from_secs(30)), "landed");
    let kept = objects
        .piece("cluster/pool-a/00000001/00")
        .expect("the writing after the delete stands");
    assert_eq!(differs(&kept, &pattern(3, piece)), None);
}

/// A store as [`MemoryObjects`], that does not say until when what was cut
/// may land: the pool waits for nothing, and only a request's condition keeps
/// what lands late from taking effect.
struct Unsettled(Arc<MemoryObjects>);

impl Objects for Unsettled {
    fn read(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        by: Instant,
        done: crate::objects::ReadAnswer,
    ) {
        self.0.read(key, from, into, by, done);
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: crate::objects::Tried,
        shape: crate::objects::Shape,
        by: Instant,
        done: crate::objects::WriteAnswer,
    ) {
        self.0.write(key, data, condition, tried, shape, by, done);
    }

    fn delete(
        &self,
        key: &str,
        tag: Option<ETag>,
        by: Instant,
        done: crate::objects::DeleteAnswer,
    ) {
        self.0.delete(key, tag, by, done);
    }

    fn head(&self, key: &str, by: Instant, done: crate::objects::HeadAnswer) {
        self.0.head(key, by, done);
    }
}

/// A delete of a segment given back is answered late and lands only after
/// the segment was written again: it is on the tag the piece had when the
/// delete was ordered, so the store refuses it, and the writing stands.
#[test]
fn a_delete_that_lands_late_is_refused_by_its_tag() {
    let objects = Arc::new(MemoryObjects::default());
    let settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
    let pool = BucketPool::new(Arc::new(Unsettled(Arc::clone(&objects))), settings);
    let piece = usize::try_from(PIECE).expect("fits");
    objects.put_piece(
        "cluster/pool-a/00000001/00",
        bytes::Bytes::from(pattern(9, piece)),
    );
    assert_eq!(pool.give_back(SEGMENT, SEGMENT), Ok(true));
    objects.land_late(1, Duration::from_millis(1500));
    assert_eq!(pool.delete(SEGMENT, SEGMENT, None), Ok(true));
    assert_eq!(
        objects.piece("cluster/pool-a/00000001/00"),
        None,
        "deleted on asking again"
    );
    pool.fresh(SEGMENT, SEGMENT);
    pool.write(SEGMENT, &pattern(3, piece))
        .expect("written after the delete");
    pool.flush().expect("flushed");
    assert!(objects.wait_landed(Duration::from_secs(30)), "landed");
    let kept = objects
        .piece("cluster/pool-a/00000001/00")
        .expect("the writing after the delete stands");
    assert_eq!(differs(&kept, &pattern(3, piece)), None);
}

/// A worker's first put of a piece is answered late, asked again, and given
/// up: the segment is not given back while the put is on its way or asked
/// again, and is once it has been given up.
#[test]
fn a_put_answered_late_holds_its_segment_while_it_is_on_its_way() {
    let objects = Arc::new(MemoryObjects::default());
    let mut settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
    settings.request = Duration::from_millis(150);
    // Long past the look below, however late a loaded machine wakes it.
    settings.patience = Duration::from_millis(2000);
    let first = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    first.fresh(0, SEGMENT);
    // Slower than a request may take: every try is answered late.
    objects.set_latency(Duration::from_millis(400));
    let (sent, came) = std::sync::mpsc::channel();
    let piece = usize::try_from(PIECE).expect("fits");
    first.write_then(
        0,
        &pattern(1, piece),
        Box::new(move |written| {
            let _ = sent.send(written);
        }),
    );
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(
        first.give_back(0, SEGMENT),
        Ok(false),
        "a put on its way, or asked again, holds the segment"
    );
    let written = came
        .recv_timeout(Duration::from_secs(10))
        .expect("answered");
    assert!(written.is_err(), "given up: {written:?}");
    assert_eq!(
        first.give_back(0, SEGMENT),
        Ok(true),
        "given back once the put is on its way no more"
    );
}

/// A piece is written again between the HEAD that gives its tag and the GET
/// of its bytes, as a fill reads it: the GET is on the tag, so the store
/// refuses it, and the piece is read again, tag and bytes of one writing.
/// The put on that tag is taken, and nothing is fenced.
#[test]
fn a_piece_written_again_between_its_head_and_its_get_is_read_again() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    let piece = usize::try_from(MIB * 4).expect("fits");
    let key = "cluster/pool-a/00000000/00";
    objects.put_piece(key, bytes::Bytes::from(pattern(1, piece)));
    objects.write_after_next_head(key, bytes::Bytes::from(pattern(2, piece)));
    let small = pattern(3, 4096);
    pool.write(8192, &small).expect("written");
    pool.flush().expect("flushed, not fenced");
    let mut wanted = pattern(2, piece);
    wanted[8192..8192 + small.len()].copy_from_slice(&small);
    let kept = objects.piece(key).expect("the piece");
    assert_eq!(
        differs(&kept, &wanted),
        None,
        "the write lands on the writing that was there when it was read"
    );
}

/// A fresh segment whose life before was never deleted: the first write of
/// a piece is refused as there already, and this worker, which holds the
/// place, writes it over on the tag there. Another fresh piece of that
/// segment takes its tag first, and is refused no more.
#[test]
fn a_life_before_not_deleted_is_written_over_on_its_tag_by_the_holder() {
    let objects = Arc::new(MemoryObjects::default());
    let piece = usize::try_from(PIECE).expect("fits");
    for at in ["00", "01"] {
        objects.put_piece(
            &format!("cluster/pool-a/00000001/{at}"),
            bytes::Bytes::from(pattern(9, piece)),
        );
    }
    let pool = pool(&objects);
    pool.held_by(holding());
    pool.fresh(SEGMENT, SEGMENT);
    pool.write(SEGMENT, &pattern(1, piece)).expect("written");
    pool.write(SEGMENT + PIECE, &pattern(2, 4096))
        .expect("written");
    pool.flush().expect("flushed, not fenced");
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000001/00").expect("there"),
            &pattern(1, piece)
        ),
        None
    );
    let mut second = pattern(2, 4096);
    second.resize(piece, 0);
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000001/01").expect("there"),
            &second[..4096]
        ),
        None
    );
    assert_eq!(
        pool.counts().failed.refused,
        1,
        "the segment's second piece took its tag first"
    );
}

/// The same, where the record says another worker holds the place now, or
/// cannot say, or no one is asked: nothing is written over, and the write
/// fails.
#[test]
fn a_put_refused_where_this_worker_is_not_known_to_hold_the_place_writes_nothing_over() {
    for holder in [
        Some(crate::Holding::Lost),
        Some(crate::Holding::Unknown(String::from("unreachable"))),
        None,
    ] {
        let objects = Arc::new(MemoryObjects::default());
        let piece = usize::try_from(PIECE).expect("fits");
        let key = "cluster/pool-a/00000001/00";
        objects.put_piece(key, bytes::Bytes::from(pattern(9, piece)));
        let mut settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
        settings.patience = Duration::from_millis(300);
        let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
        if let Some(holding) = holder.clone() {
            pool.held_by(Arc::new(move |_| holding.clone()));
        }
        pool.fresh(SEGMENT, SEGMENT);
        let written = pool.write(SEGMENT, &pattern(1, piece));
        assert!(written.is_err(), "{holder:?}: {written:?}");
        assert_eq!(
            differs(&objects.piece(key).expect("there"), &pattern(9, piece)),
            None,
            "{holder:?}: the other writing stands"
        );
    }
}

/// A first put of a worker answered late lands after the segment was given
/// back and written by the next worker: it was on there being none, so the
/// store refuses it, and the next worker's bytes are what the bucket keeps.
/// No hold: the store arbitrates.
#[test]
fn a_first_put_landing_late_after_the_next_holder_wrote_is_refused() {
    let objects = Arc::new(MemoryObjects::default());
    let settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
    let first = BucketPool::new(Arc::new(Arc::clone(&objects)), settings.clone());
    first.held_by(holding());
    first.fresh(0, SEGMENT);
    let piece = usize::try_from(PIECE).expect("fits");
    objects.land_late(1, Duration::from_secs(2));
    first
        .write(0, &pattern(1, piece))
        .expect("taken on asking again");
    assert_eq!(first.give_back(0, SEGMENT), Ok(true), "nothing holds it");
    let second = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    second.held_by(holding());
    second.fresh(0, SEGMENT);
    second
        .write(0, &pattern(2, piece))
        .expect("the second worker writes");
    second.flush().expect("flushed");
    assert!(objects.wait_landed(Duration::from_secs(30)), "landed");
    assert_eq!(
        differs(
            &objects
                .piece("cluster/pool-a/00000000/00")
                .expect("the piece"),
            &pattern(2, piece)
        ),
        None,
        "the second worker's bytes stand"
    );
}

/// A full piece written whole, let go, and written whole again goes on the
/// tag it kept: one request, no HEAD.
#[test]
fn a_piece_let_go_is_written_again_on_the_tag_it_kept() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.fresh(0, SEGMENT);
    let piece = usize::try_from(PIECE).expect("fits");
    pool.write(0, &pattern(1, piece)).expect("written");
    pool.flush().expect("flushed");
    let asked = objects.requests();
    pool.write(0, &pattern(2, piece)).expect("written again");
    pool.flush().expect("flushed");
    assert_eq!(objects.requests() - asked, 1, "the put alone");
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000000/00").expect("there"),
            &pattern(2, piece)
        ),
        None
    );
}

/// A place the store keeps refusing, though this worker holds it: a deposed
/// writer, cut off from the cluster, writes it between each HEAD and put.
/// The holder's flush fails, the pool is not fenced, and a later flush with
/// that writer gone quiet writes over it; the deposed writer's next put is
/// refused, the record says it lost the place, and it is fenced.
#[test]
fn a_put_refused_round_after_round_fails_the_flush_and_fences_only_who_lost() {
    let objects = Arc::new(MemoryObjects::default());
    let piece = usize::try_from(PIECE).expect("fits");
    let key = "cluster/pool-a/00000001/00";
    let mut settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
    settings.patience = Duration::from_millis(1500);
    let deposed = BucketPool::new(Arc::new(Arc::clone(&objects)), settings.clone());
    deposed.held_by(Arc::new(|_| crate::Holding::Lost));
    deposed.fresh(SEGMENT, SEGMENT);
    deposed
        .write(SEGMENT, &pattern(9, piece))
        .expect("the deposed writer's piece");
    deposed.flush().expect("flushed");
    let holder = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    holder.held_by(holding());
    holder.fresh(SEGMENT, SEGMENT);
    // The deposed writer writes between each of the holder's HEADs and puts,
    // for as long as the holder's patience lasts.
    for round in 0..64 {
        objects.write_after_next_head(key, bytes::Bytes::from(pattern(10 + round, piece)));
    }
    let lost = holder.write(SEGMENT, &pattern(1, piece));
    assert!(lost.is_err(), "the write fails: {lost:?}");
    // And one flush with it.
    assert!(holder.flush().is_err(), "the flush after it fails");
    assert!(
        !lost
            .unwrap_err()
            .to_string()
            .contains("writes no more of it"),
        "as a put not answered, not a fence"
    );
    objects.clear_after_head();
    holder
        .write(SEGMENT, &pattern(2, piece))
        .and_then(|()| holder.flush())
        .expect("not fenced: a later flush writes over");
    assert_eq!(
        differs(&objects.piece(key).expect("there"), &pattern(2, piece)),
        None
    );
    let fenced = deposed
        .write(SEGMENT, &pattern(3, piece))
        .and_then(|()| deposed.flush());
    assert!(
        fenced
            .as_ref()
            .is_err_and(|why| why.to_string().contains("writes no more of it")),
        "the deposed writer is fenced: {fenced:?}"
    );
    assert_eq!(
        differs(&objects.piece(key).expect("there"), &pattern(2, piece)),
        None,
        "the holder's bytes stay"
    );
}

/// A put refused where this worker holds the place, while the HEAD that
/// would give the tag there fails: nothing is written over and the pool is
/// not fenced. Once a HEAD answers within the patience, the piece is written
/// over; if none does, the write fails, and a later one writes over.
#[test]
fn a_put_refused_while_its_head_fails_is_not_fenced() {
    let piece = usize::try_from(PIECE).expect("fits");
    let key = "cluster/pool-a/00000000/00";
    for heads in [1, 1000] {
        let objects = Arc::new(MemoryObjects::default());
        objects.put_piece(key, bytes::Bytes::from(pattern(9, piece)));
        let mut settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
        settings.patience = Duration::from_millis(1500);
        let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
        pool.held_by(holding());
        pool.fresh(0, SEGMENT);
        objects.fail_heads(heads);
        let written = pool.write(0, &pattern(1, piece));
        match heads {
            1 => assert_eq!(written, Ok(()), "written over once a HEAD answers"),
            _ => {
                assert!(written.is_err(), "no HEAD answers within the patience");
                assert!(
                    !written
                        .unwrap_err()
                        .to_string()
                        .contains("writes no more of it"),
                    "not fenced"
                );
                assert!(pool.flush().is_err(), "the flush after it fails");
                objects.fail_heads(0);
                pool.write(0, &pattern(1, piece))
                    .and_then(|()| pool.flush())
                    .expect("a later write writes over");
            }
        }
        assert_eq!(
            differs(&objects.piece(key).expect("there"), &pattern(1, piece)),
            None,
            "{heads} HEADs failed"
        );
    }
}

/// A place given back and granted again, to another worker or to the same
/// worker for another layer, while a first put of its life before is still
/// on its way (answered late, asked again and taken, and landing later):
/// landing before the new holder's first write, that write is refused, and
/// the holder (the record says the place is its own) writes over on the tag
/// there; landing after, the old put is refused by its own condition.
/// Either way the new holder's bytes are what the bucket keeps.
#[test]
fn a_late_first_put_of_a_life_before_never_outlives_the_next_holders_write() {
    let piece = usize::try_from(PIECE).expect("fits");
    let key = "cluster/pool-a/00000000/00";
    let lands = Duration::from_millis(2500);
    for another_worker in [true, false] {
        for lands_first in [true, false] {
            let objects = Arc::new(MemoryObjects::default());
            let settings = Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT);
            let first = BucketPool::new(Arc::new(Arc::clone(&objects)), settings.clone());
            first.held_by(holding());
            first.fresh(0, SEGMENT);
            objects.land_late(1, lands);
            first
                .write(0, &pattern(1, piece))
                .expect("taken on asking again");
            assert_eq!(first.give_back(0, SEGMENT), Ok(true));
            // Its delete, done: the place is empty until the late try lands.
            objects.delete_now(key);
            let next = match another_worker {
                true => {
                    let next = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
                    next.held_by(holding());
                    next
                }
                false => first.clone(),
            };
            next.fresh(0, SEGMENT);
            if lands_first {
                assert!(objects.wait_landed(Duration::from_secs(30)), "landed");
                assert_eq!(
                    differs(&objects.piece(key).expect("landed"), &pattern(1, piece)),
                    None,
                    "the late try landed on no object"
                );
            }
            next.write(0, &pattern(2, piece))
                .expect("the next holder writes");
            next.flush().expect("flushed");
            if !lands_first {
                assert!(objects.wait_landed(Duration::from_secs(30)), "landed");
            }
            assert_eq!(
                differs(&objects.piece(key).expect("the piece"), &pattern(2, piece)),
                None,
                "another worker {another_worker}, landing first {lands_first}"
            );
        }
    }
}

/// What a request to the store answers, waited for.
fn answered<T: Send + 'static>(ask: impl FnOnce(Box<dyn FnOnce(T) + Send>)) -> T {
    let (sent, came) = std::sync::mpsc::channel();
    ask(Box::new(move |answer| {
        let _ = sent.send(answer);
    }));
    came.recv().expect("answered")
}

/// The give-back case that was left to the store: a place granted again
/// whose next holder writes the very bytes of its life before, on a store
/// that tags by content. Each writing's header is its own, so the two
/// writings have two tags; a late put and a late delete of the life before,
/// on its tag, are both refused, and the next holder's piece stands.
#[test]
fn a_late_put_and_delete_of_a_life_before_never_take_the_next_holders_same_bytes() {
    use crate::objects::Tried;
    let piece = usize::try_from(PIECE).expect("fits");
    let key = "cluster/pool-a/00000000/00";
    let objects = Arc::new(MemoryObjects::tagging_by_content());
    let same = pattern(5, piece);
    let before = pool(&objects);
    before.held_by(holding());
    before.fresh(0, SEGMENT);
    before.write(0, &same).expect("the life before");
    before.flush().expect("flushed");
    let old = objects.tag(key).expect("its tag");
    assert_eq!(before.give_back(0, SEGMENT), Ok(true));
    objects.delete_now(key);
    let next = pool(&objects);
    next.held_by(holding());
    next.fresh(0, SEGMENT);
    next.write(0, &same).expect("the same bytes again");
    next.flush().expect("flushed");
    let new = objects.tag(key).expect("its tag");
    assert_ne!(old, new, "the same piece, two writings, two tags");
    let by = || Instant::now() + Duration::from_secs(5);
    let late_delete = answered(|done| objects.delete(key, Some(old.clone()), by(), done));
    assert_eq!(late_delete, Err(Failure::Refused), "the late delete");
    let late_put = answered(|done| {
        objects.write(
            key,
            object_of(&pattern(6, piece)),
            Condition::IfMatch(old.clone()),
            Tried::First,
            crate::objects::Shape::Grows,
            by(),
            done,
        )
    });
    assert_eq!(late_put, Err(Failure::Refused), "the late put");
    assert_eq!(
        differs(&objects.piece(key).expect("there"), &same),
        None,
        "the next holder's piece stands"
    );
}

/// A new pool's marker is written at its first open and found at the next;
/// a pool with pieces and no marker (an earlier build's) and one marked with
/// another layout are refused in words.
#[test]
fn a_pool_is_opened_only_on_its_own_layout() {
    let objects = Arc::new(MemoryObjects::default());
    assert_eq!(
        crate::layout(&objects, "cluster/pool-a"),
        Ok(crate::Found::Written)
    );
    assert_eq!(
        objects.get("cluster/pool-a/layout").as_deref(),
        Some(crate::LAYOUT_LINE.as_bytes())
    );
    assert_eq!(
        crate::layout(&objects, "cluster/pool-a"),
        Ok(crate::Found::Marked)
    );
    let earlier = Arc::new(MemoryObjects::default());
    earlier.put(
        "cluster/pool-b/0000002a/01",
        bytes::Bytes::from(pattern(1, 4096)),
    );
    let refused = crate::layout(&earlier, "cluster/pool-b").expect_err("an earlier build's");
    assert!(
        refused.to_string().contains("made by an earlier build")
            && refused.to_string().contains("cluster/pool-b/0000002a/01"),
        "{refused}"
    );
    assert!(earlier.get("cluster/pool-b/layout").is_none(), "not marked");
    let other = Arc::new(MemoryObjects::default());
    other.put(
        "cluster/pool-c/layout",
        bytes::Bytes::from_static(b"virtax bucket pool, layout 9\n"),
    );
    let refused = crate::layout(&other, "cluster/pool-c").expect_err("another layout");
    assert!(refused.to_string().contains("another layout"), "{refused}");
}

/// Two workers open a new pool at once: both find no marker and no piece,
/// both write the marker on there being none, one is refused, reads the
/// marker the other wrote, and goes on.
#[test]
fn two_workers_opening_a_new_pool_at_once_both_go_on() {
    let objects = Arc::new(MemoryObjects::default());
    // Each answer late enough that both have listed before either writes.
    objects.set_latency(Duration::from_millis(100));
    let found = std::thread::scope(|scope| {
        let opened: Vec<_> = (0..2)
            .map(|_| scope.spawn(|| crate::layout(&objects, "cluster/pool-a")))
            .collect();
        let mut found: Vec<_> = opened
            .into_iter()
            .map(|opened| opened.join().expect("joined").expect("opened"))
            .collect();
        found.sort_by_key(|found| *found == crate::Found::Marked);
        found
    });
    assert_eq!(found, vec![crate::Found::Written, crate::Found::Marked]);
}

/// A piece without a header of this layout (written by an earlier build) is
/// not read as a piece: the write that would fill from it fails, in words.
#[test]
fn a_piece_without_a_header_is_refused_not_misread() {
    let objects = Arc::new(MemoryObjects::default());
    objects.put(
        "cluster/pool-a/00000000/00",
        bytes::Bytes::from(pattern(1, 8192)),
    );
    let pool = pool(&objects);
    let filled = pool.write(4096, &pattern(2, 4096));
    assert!(
        filled
            .as_ref()
            .is_err_and(|why| why.to_string().contains("no piece header")),
        "{filled:?}"
    );
}

/// A store that keeps, for each write, its key, how it was tried and its
/// shape, in order.
struct Asking {
    objects: Arc<MemoryObjects>,
    appends: bool,
    asked: Mutex<Vec<(String, crate::objects::Tried, crate::objects::Shape)>>,
    appended: Mutex<Vec<(String, crate::objects::Tried)>>,
}

impl Asking {
    fn new(objects: &Arc<MemoryObjects>, appends: bool) -> Arc<Self> {
        Arc::new(Self {
            objects: Arc::clone(objects),
            appends,
            asked: Mutex::new(Vec::new()),
            appended: Mutex::new(Vec::new()),
        })
    }

    fn asked(&self) -> Vec<(String, crate::objects::Tried, crate::objects::Shape)> {
        self.asked.lock().expect("the asked").clone()
    }

    /// The appends asked, in order: each key and how it was tried.
    fn appends_asked(&self) -> Vec<(String, crate::objects::Tried)> {
        self.appended.lock().expect("the asked").clone()
    }
}

impl Objects for Asking {
    fn read(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        by: Instant,
        done: crate::objects::ReadAnswer,
    ) {
        self.objects.read(key, from, into, by, done);
    }

    fn read_if(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        tag: ETag,
        by: Instant,
        done: crate::objects::ReadAnswer,
    ) {
        self.objects.read_if(key, from, into, tag, by, done);
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: crate::objects::Tried,
        shape: crate::objects::Shape,
        by: Instant,
        done: crate::objects::WriteAnswer,
    ) {
        self.asked
            .lock()
            .expect("the asked")
            .push((key.to_owned(), tried, shape));
        self.objects
            .write(key, data, condition, tried, shape, by, done);
    }

    fn delete(
        &self,
        key: &str,
        tag: Option<ETag>,
        by: Instant,
        done: crate::objects::DeleteAnswer,
    ) {
        self.objects.delete(key, tag, by, done);
    }

    fn appends(&self) -> bool {
        self.appends
    }

    fn append(
        &self,
        key: &str,
        offset: u64,
        data: bytes::Bytes,
        condition: Condition,
        tried: crate::objects::Tried,
        by: Instant,
        done: crate::objects::WriteAnswer,
    ) {
        self.appended
            .lock()
            .expect("the asked")
            .push((key.to_owned(), tried));
        self.objects
            .append(key, offset, data, condition, tried, by, done);
    }

    fn head(&self, key: &str, by: Instant, done: crate::objects::HeadAnswer) {
        self.objects.head(key, by, done);
    }
}

/// A put the store refused, written again on the tag there because the
/// record says this worker holds the place, is asked as held: the first try
/// as first.
#[test]
fn a_put_written_over_on_the_tag_there_for_the_holder_is_asked_as_held() {
    let objects = Arc::new(MemoryObjects::default());
    let piece = usize::try_from(PIECE).expect("fits");
    objects.put_piece(
        "cluster/pool-a/00000001/00",
        bytes::Bytes::from(pattern(9, piece)),
    );
    let asking = Asking::new(&objects, false);
    let pool = BucketPool::new(
        Arc::clone(&asking) as Arc<dyn Objects>,
        Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT),
    );
    pool.held_by(holding());
    pool.fresh(SEGMENT, SEGMENT);
    pool.write(SEGMENT, &pattern(1, piece)).expect("written");
    pool.flush().expect("flushed, not fenced");
    let tries: Vec<crate::objects::Tried> = asking
        .asked()
        .into_iter()
        .filter(|(key, ..)| key == "cluster/pool-a/00000001/00")
        .map(|(_, tried, _)| tried)
        .collect();
    assert_eq!(
        tries,
        [crate::objects::Tried::First, crate::objects::Tried::Held]
    );
}

/// The pieces of a segment the engine said it writes whole are put in that
/// shape, the others as pieces that grow; a segment given back, forgotten
/// or granted afresh is one that grows again until it is said once more.
#[test]
fn a_segment_said_to_be_of_a_shape_is_put_in_it_until_its_life_here_ends() {
    use crate::objects::Shape;
    let objects = Arc::new(MemoryObjects::appending());
    let asking = Asking::new(&objects, true);
    let pool = BucketPool::new(
        Arc::clone(&asking) as Arc<dyn Objects>,
        Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT),
    );
    let shapes = |asking: &Asking| -> Vec<(String, Shape)> {
        asking
            .asked()
            .into_iter()
            .map(|(key, _, shape)| (key, shape))
            .collect()
    };
    pool.held_by(holding());
    pool.fresh(0, 2 * SEGMENT);
    pool.shaped(SEGMENT, SEGMENT, crate::objects::Shape::Whole);
    pool.write(0, &pattern(1, 4096)).expect("written");
    pool.write(SEGMENT, &pattern(2, 4096)).expect("written");
    pool.flush().expect("flushed");
    let asked: std::collections::BTreeMap<String, Shape> = shapes(&asking).into_iter().collect();
    assert_eq!(asked.get("cluster/pool-a/00000000/00"), Some(&Shape::Grows));
    assert_eq!(asked.get("cluster/pool-a/00000001/00"), Some(&Shape::Whole));
    assert!(pool.give_back(SEGMENT, SEGMENT).expect("given back"));
    pool.fresh(SEGMENT, SEGMENT);
    pool.write(SEGMENT, &pattern(3, 4096)).expect("written");
    pool.flush().expect("flushed");
    assert_eq!(
        shapes(&asking).last(),
        Some(&(String::from("cluster/pool-a/00000001/00"), Shape::Grows)),
        "given back and granted afresh, it grows until said again"
    );
}

/// A pool on an appending store whose requests are answered within
/// `patience`, its writes counted whole or appended.
fn impatient_pool(objects: &Arc<MemoryObjects>) -> (BucketPool, Arc<Asking>) {
    let asking = Asking::new(objects, true);
    let pool = BucketPool::new(
        Arc::clone(&asking) as Arc<dyn Objects>,
        Settings {
            request: Duration::from_millis(300),
            patience: Duration::from_secs(1),
            ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
        },
    );
    (pool, asking)
}

/// An append the store took but whose answer was lost, and then could not
/// be asked again within the volume's patience, fails its flush. The next
/// flush appends again from where the bucket last said the tail ends, as
/// one that may have been taken: the store settles what it holds, and the
/// rest goes on after it. The tail holds each byte once, and nothing of it
/// is put whole again.
#[test]
fn an_append_lost_past_the_patience_is_settled_by_the_next_flush_not_put_whole() {
    let objects = Arc::new(MemoryObjects::appending());
    let (pool, asking) = impatient_pool(&objects);
    pool.write(0, &pattern(1, 8192)).expect("written");
    pool.flush().expect("put whole, first");
    pool.write(8192, &pattern(2, 8192)).expect("written");
    objects.take_and_answer_late(1);
    let breaking = {
        let objects = Arc::clone(&objects);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            objects.set_broken(true);
        })
    };
    assert!(pool.flush().is_err(), "the append was not answered in time");
    breaking.join().expect("broken");
    assert_eq!(objects.appended(), 1, "the store took it all the same");
    objects.set_broken(false);
    pool.write(16384, &pattern(3, 8192)).expect("written");
    pool.flush().expect("settled and the rest appended");
    let mut expected = pattern(1, 8192);
    expected.extend_from_slice(&pattern(2, 8192));
    expected.extend_from_slice(&pattern(3, 8192));
    assert_eq!(
        differs(&objects.piece(TAIL).expect("the tail"), &expected),
        None
    );
    assert_eq!(asking.asked().len(), 1, "put whole only at first");
}

/// The same where the append never reached the store: the next flush
/// appends it and the rest from where the tail ends, nothing put whole.
#[test]
fn an_append_that_never_landed_is_appended_by_the_next_flush_not_put_whole() {
    let objects = Arc::new(MemoryObjects::appending());
    let (pool, asking) = impatient_pool(&objects);
    pool.write(0, &pattern(1, 8192)).expect("written");
    pool.flush().expect("put whole, first");
    pool.write(8192, &pattern(2, 8192)).expect("written");
    objects.set_broken(true);
    assert!(pool.flush().is_err(), "the store out of reach");
    objects.set_broken(false);
    pool.write(16384, &pattern(3, 8192)).expect("written");
    pool.flush().expect("appended");
    let mut expected = pattern(1, 8192);
    expected.extend_from_slice(&pattern(2, 8192));
    expected.extend_from_slice(&pattern(3, 8192));
    assert_eq!(
        differs(&objects.piece(TAIL).expect("the tail"), &expected),
        None
    );
    assert_eq!(asking.asked().len(), 1, "put whole only at first");
}

/// A worker that took a tail over (or started again) writes again bytes the
/// bucket already has, as a push behind a lost mark does: the same bytes
/// change nothing, and only what is new is appended; one byte that differs
/// is a change, and the piece is put whole.
#[test]
fn bytes_written_again_the_same_below_the_end_are_not_put_whole() {
    let objects = Arc::new(MemoryObjects::appending());
    let first = appending_pool(Arc::new(Arc::clone(&objects)));
    first.write(0, &pattern(1, 8192)).expect("written");
    first.flush().expect("put");
    drop(first);
    let asking = Asking::new(&objects, true);
    let again = appending_pool(Arc::clone(&asking) as Arc<dyn Objects>);
    let appended = objects.appended();
    again.write(0, &pattern(1, 8192)).expect("the same bytes");
    again.write(8192, &pattern(2, 4096)).expect("new ones");
    again.flush().expect("appended");
    assert!(
        asking.asked().is_empty(),
        "nothing put whole: {:?}",
        asking.asked()
    );
    assert_eq!(objects.appended(), appended + 1, "the new bytes appended");
    let mut expected = pattern(1, 8192);
    expected.extend_from_slice(&pattern(2, 4096));
    assert_eq!(
        differs(&objects.piece(TAIL).expect("the tail"), &expected),
        None
    );
    let mut changed = pattern(1, 4096);
    changed[100] ^= 1;
    again.write(0, &changed).expect("a byte that differs");
    again.flush().expect("put whole");
    assert_eq!(
        asking.asked().len(),
        1,
        "put whole for a change below the end"
    );
}

/// A whole piece written again with the bytes the bucket has puts nothing.
#[test]
fn a_whole_piece_written_again_the_same_puts_nothing() {
    let objects = Arc::new(MemoryObjects::appending());
    let piece = usize::try_from(PIECE).expect("fits");
    let first = appending_pool(Arc::new(Arc::clone(&objects)));
    first.write(0, &pattern(1, piece)).expect("written");
    first.flush().expect("put");
    drop(first);
    let asking = Asking::new(&objects, true);
    let again = appending_pool(Arc::clone(&asking) as Arc<dyn Objects>);
    let appended = objects.appended();
    again.write(0, &pattern(1, piece)).expect("the same bytes");
    again.flush().expect("nothing to put");
    assert!(asking.asked().is_empty(), "nothing put whole");
    assert_eq!(objects.appended(), appended, "nothing appended");
}

/// A store that refuses an append though the tail is still the writing it
/// was asked on (a condition refused wrongly): the record says this worker
/// holds the place, the HEAD gives the same tag, and the same append is asked
/// again, held. It is appended, nothing is put whole, nothing fenced.
#[test]
fn a_refusal_where_the_tag_there_is_ours_is_asked_again_held_not_put_whole() {
    use crate::objects::Tried;
    let objects = Arc::new(MemoryObjects::appending());
    let asking = Asking::new(&objects, true);
    let pool = appending_pool(Arc::clone(&asking) as Arc<dyn Objects>);
    pool.held_by(holding());
    pool.write(0, &pattern(1, 8192)).expect("written");
    pool.flush().expect("put whole, first");
    pool.write(8192, &pattern(2, 8192)).expect("written");
    objects.refuse_next(1);
    pool.flush().expect("appended, not fenced");
    assert_eq!(asking.asked().len(), 1, "put whole only at first");
    assert_eq!(
        asking.appends_asked(),
        [
            (String::from(TAIL), Tried::First),
            (String::from(TAIL), Tried::Held)
        ]
    );
    let mut expected = pattern(1, 8192);
    expected.extend_from_slice(&pattern(2, 8192));
    assert_eq!(
        differs(&objects.piece(TAIL).expect("the tail"), &expected),
        None
    );
    assert_eq!(pool.counts().failed.refused, 1, "the one refusal");
}

/// A piece this worker let go, whose tag it kept, found missing as it fills
/// it to write into it, is filled once it is there again, not taken as
/// empty: what the bucket had of it is kept.
#[test]
fn a_fill_under_a_known_tag_waits_for_the_object_not_empty() {
    let objects = Arc::new(MemoryObjects::appending());
    let pool = BucketPool::new(
        Arc::new(Arc::clone(&objects)),
        Settings {
            request: Duration::from_millis(300),
            patience: Duration::from_secs(3),
            tails_kept: 0,
            ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
        },
    );
    pool.write(0, &pattern(1, 8192)).expect("written");
    pool.flush().expect("put and let go");
    objects.missing_next(1);
    pool.write(4096, &pattern(2, 4096))
        .expect("filled, then written");
    pool.flush().expect("put");
    let mut expected = pattern(1, 8192);
    expected[4096..].copy_from_slice(&pattern(2, 4096));
    assert_eq!(
        differs(&objects.piece(TAIL).expect("the tail"), &expected),
        None
    );
}

/// A segment the cluster freed of the layer it was made the place of here,
/// with no give-back of this worker's (a removed disk's or point's): written
/// here in this life, its tail still kept, it is deleted all the same when
/// the delete names that layer, and only then.
#[test]
fn a_segment_freed_of_its_layer_is_deleted_when_the_delete_names_that_layer() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.fresh(SEGMENT, SEGMENT);
    pool.owned_by(SEGMENT, SEGMENT, "disk dsk_a-0");
    pool.write(SEGMENT, &pattern(7, (5 * MIB) as usize))
        .unwrap();
    pool.flush().unwrap();
    assert_eq!(
        pool.delete(SEGMENT, SEGMENT, None),
        Ok(false),
        "written here: no delete without its layer"
    );
    assert_eq!(
        pool.delete(SEGMENT, SEGMENT, Some("disk dsk_b-0")),
        Ok(false),
        "nor one naming another layer"
    );
    assert_eq!(
        pool.delete(SEGMENT, SEGMENT, Some("disk dsk_a-0")),
        Ok(true)
    );
    assert!(objects.keys().is_empty(), "every piece of it deleted");
    let mut read = vec![1; 8192];
    self::pool(&objects)
        .read(SEGMENT + 4 * MIB, &mut read)
        .unwrap();
    assert!(read.iter().all(|byte| *byte == 0), "it reads as nothing");
}

/// The same segment granted again here to another layer, and written for
/// it, before the delete naming the freed layer comes: the new writing is
/// the other layer's, and the delete leaves it.
#[test]
fn a_segment_freed_and_granted_again_is_not_deleted_for_the_layer_it_was_freed_of() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.fresh(SEGMENT, SEGMENT);
    pool.owned_by(SEGMENT, SEGMENT, "disk dsk_a-0");
    pool.write(SEGMENT, &pattern(8, (4 * MIB) as usize))
        .unwrap();
    pool.flush().unwrap();
    // Granted again here: the record says this worker holds it.
    pool.held_by(Arc::new(|_| Holding::Holds));
    pool.fresh(SEGMENT, SEGMENT);
    pool.owned_by(SEGMENT, SEGMENT, "memory point-b");
    let written = pattern(9, (4 * MIB) as usize);
    pool.write(SEGMENT, &written).unwrap();
    pool.flush().unwrap();
    let requests = objects.requests();
    assert_eq!(
        pool.delete(SEGMENT, SEGMENT, Some("disk dsk_a-0")),
        Ok(false)
    );
    assert_eq!(objects.requests(), requests, "nothing asked");
    assert_eq!(
        differs(
            &objects.piece("cluster/pool-a/00000001/00").unwrap(),
            &written
        ),
        None,
        "the new writing stands"
    );
}

/// A freed layer's piece written and never put (its flush never came) is
/// let go of with the layer: the segment is deleted, not kept for ever.
#[test]
fn a_freed_layers_piece_written_and_never_put_is_let_go_of_with_it() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = pool(&objects);
    pool.fresh(SEGMENT, SEGMENT);
    pool.owned_by(SEGMENT, SEGMENT, "disk dsk_a-0");
    pool.write(SEGMENT, &pattern(10, (5 * MIB) as usize))
        .unwrap();
    pool.flush().unwrap();
    pool.write(SEGMENT + 5 * MIB, &pattern(11, 4096)).unwrap();
    assert_eq!(
        pool.delete(SEGMENT, SEGMENT, Some("disk dsk_a-0")),
        Ok(true)
    );
    assert!(objects.keys().is_empty(), "every piece of it deleted");
    pool.flush().expect("nothing of it is left to put");
}

/// A read of a piece whose tag this worker knows, kept or let go, that finds
/// the object missing (moved onto its key, or written again in place) asks
/// again and reads its bytes; missing for good, the read fails, never
/// zeroes. A pool that knows no tag of it reads zeroes, as before.
#[test]
fn a_read_of_a_piece_whose_tag_is_known_found_missing_is_asked_again_never_zeroes() {
    let objects = Arc::new(MemoryObjects::appending());
    let settings = Settings {
        request: Duration::from_millis(300),
        patience: Duration::from_secs(2),
        tails_kept: 0,
        ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
    };
    let pool = BucketPool::new(Arc::new(Arc::clone(&objects)), settings.clone());
    pool.write(0, &pattern(1, 8192)).expect("written");
    pool.flush().expect("put and let go");
    let mut read = vec![0; 8192];
    objects.missing_next(1);
    pool.read(0, &mut read).expect("asked again");
    assert_eq!(
        differs(&read, &pattern(1, 8192)),
        None,
        "the bytes, not zeroes"
    );
    objects.missing_next(1000);
    assert!(
        pool.read(0, &mut read).is_err(),
        "missing for good: a failure, not zeroes"
    );
    objects.missing_next(0);
    let other = BucketPool::new(Arc::new(Arc::clone(&objects)), settings);
    objects.missing_next(1);
    let mut unknown = vec![1; 8192];
    other.read(0, &mut unknown).expect("read");
    assert!(
        unknown.iter().all(|byte| *byte == 0),
        "no tag known: zeroes"
    );
}

/// A store whose next append fails as it is told, taking nothing; and how
/// each append was asked.
struct FailingOnce {
    objects: Arc<MemoryObjects>,
    failures: Mutex<Vec<Failure>>,
    asked: Mutex<Vec<crate::objects::Tried>>,
}

impl Objects for FailingOnce {
    fn read(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        by: Instant,
        done: crate::objects::ReadAnswer,
    ) {
        self.objects.read(key, from, into, by, done);
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: crate::objects::Tried,
        shape: crate::objects::Shape,
        by: Instant,
        done: crate::objects::WriteAnswer,
    ) {
        self.objects
            .write(key, data, condition, tried, shape, by, done);
    }

    fn delete(
        &self,
        key: &str,
        tag: Option<ETag>,
        by: Instant,
        done: crate::objects::DeleteAnswer,
    ) {
        self.objects.delete(key, tag, by, done);
    }

    fn appends(&self) -> bool {
        true
    }

    fn head(&self, key: &str, by: Instant, done: crate::objects::HeadAnswer) {
        self.objects.head(key, by, done);
    }

    fn append(
        &self,
        key: &str,
        offset: u64,
        data: bytes::Bytes,
        condition: Condition,
        tried: crate::objects::Tried,
        by: Instant,
        done: crate::objects::WriteAnswer,
    ) {
        self.asked.lock().expect("asked").push(tried);
        let failure = self.failures.lock().expect("failures").pop();
        if let Some(failure) = failure {
            return done(Err(failure));
        }
        self.objects
            .append(key, offset, data, condition, tried, by, done);
    }
}

/// An append that failed having sent nothing (the client had no token) is
/// asked again, within the patience and after it, as a first one, as nothing
/// of it can have landed; one that failed Gone, as one that may have.
#[test]
fn an_append_that_sent_nothing_is_asked_next_as_a_first_one() {
    for (failure, next) in [
        (
            Failure::Unsent(String::from("no token")),
            crate::objects::Tried::First,
        ),
        (
            Failure::Gone(String::from("cut")),
            crate::objects::Tried::Again,
        ),
    ] {
        let objects = Arc::new(MemoryObjects::appending());
        let failing = Arc::new(FailingOnce {
            objects: Arc::clone(&objects),
            failures: Mutex::new(Vec::new()),
            asked: Mutex::new(Vec::new()),
        });
        let pool = BucketPool::new(
            Arc::clone(&failing) as Arc<dyn Objects>,
            Settings {
                request: Duration::from_millis(200),
                patience: Duration::from_millis(300),
                ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
            },
        );
        pool.write(0, &pattern(1, 8192)).expect("written");
        pool.flush().expect("put");
        // Failed twice: asked again within the patience, then past it.
        *failing.failures.lock().expect("failures") = vec![failure.clone(), failure.clone()];
        pool.write(8192, &pattern(2, 8192)).expect("written");
        assert!(pool.flush().is_err(), "{failure:?}: the flush fails");
        // A failure past a flush's return fails the next one, once.
        let flushed = (0..3).any(|_| pool.flush().is_ok());
        assert!(flushed, "{failure:?}: asked again and appended");
        let asked = failing.asked.lock().expect("asked").clone();
        // Its first try, its try within the patience, the next flush's.
        assert_eq!(
            asked,
            [crate::objects::Tried::First, next, next],
            "{failure:?}: {asked:?}"
        );
        let mut expected = pattern(1, 8192);
        expected.extend_from_slice(&pattern(2, 8192));
        assert_eq!(
            differs(&objects.piece(TAIL).expect("the tail"), &expected),
            None
        );
    }
}

/// An S3 pool volume's keys begin with its prefix exactly as written, a
/// trailing slash included (`p/` gives `p//…`): its layout is released, and
/// only a zonal volume's prefix drops its trailing slashes.
#[test]
fn an_s3_pools_keys_keep_its_prefix_as_written() {
    let objects = Arc::new(MemoryObjects::default());
    let pool = BucketPool::new(
        Arc::new(Arc::clone(&objects)),
        Settings::new("cluster/b/", 4 * SEGMENT, SEGMENT),
    );
    assert_eq!(pool.key(0), "cluster/b//00000000/00");
    let pool = BucketPool::new(
        Arc::new(Arc::clone(&objects)),
        Settings::new("cluster/b", 4 * SEGMENT, SEGMENT),
    );
    assert_eq!(pool.key(0), "cluster/b/00000000/00");
}

/// A piece's marks (the tag of the writing it was let go on, and whether it
/// is fresh) are let go only once what replaces them is held: a look that
/// fails leaves them as they were, so that a later write fills under the
/// same tag, and a missing object then is waited for, never taken as
/// empty.
#[test]
fn a_look_that_fails_leaves_a_piece_s_marks_as_they_were() {
    for (store, objects) in [
        ("appending", MemoryObjects::appending()),
        ("plain", MemoryObjects::default()),
        ("appending, held", MemoryObjects::appending_held()),
    ] {
        let objects = Arc::new(objects);
        let pool = BucketPool::new(
            Arc::new(Arc::clone(&objects)),
            Settings {
                request: Duration::from_millis(300),
                patience: Duration::from_secs(2),
                tails_kept: 0,
                ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
            },
        );
        pool.held_by(holding());
        pool.write(0, &pattern(1, 8192)).expect("written");
        pool.flush().expect("put and let go");
        objects.fail_heads(1000);
        assert!(
            pool.write(4096, &pattern(2, 4096)).is_err(),
            "{store}: the look fails"
        );
        objects.fail_heads(0);
        objects.missing_next(1);
        pool.write(4096, &pattern(3, 4096))
            .expect("filled under the tag kept, then written");
        pool.flush().expect("put on the tag kept");
        let mut expected = pattern(1, 8192);
        expected[4096..].copy_from_slice(&pattern(3, 4096));
        assert_eq!(
            differs(&objects.piece(TAIL).expect("the tail"), &expected),
            None,
            "{store}"
        );
    }
}

/// Pieces their writer says are written are known after a start, as their
/// tags are within a life: a first write into one, the object found missing
/// once, fills from the bucket once it is there, never from empty, on every
/// store.
#[test]
fn a_piece_said_written_is_waited_for_after_a_start_never_taken_as_empty() {
    for (store, objects) in [
        ("appending", MemoryObjects::appending()),
        ("plain", MemoryObjects::default()),
        ("appending, held", MemoryObjects::appending_held()),
    ] {
        let objects = Arc::new(objects);
        let started = |objects: &Arc<MemoryObjects>| {
            let pool = BucketPool::new(
                Arc::new(Arc::clone(objects)),
                Settings {
                    request: Duration::from_millis(300),
                    patience: Duration::from_secs(2),
                    tails_kept: 0,
                    ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
                },
            );
            pool.held_by(holding());
            pool
        };
        let before = started(&objects);
        before.write(0, &pattern(1, 8192)).expect("written");
        before.flush().expect("put");
        drop(before);
        let after = started(&objects);
        after.written(0, 8192);
        objects.missing_next(1);
        after
            .write(8192, &pattern(2, 4096))
            .expect("filled from the bucket, then written");
        after.flush().expect("put on the tag read");
        let mut expected = pattern(1, 8192);
        expected.extend_from_slice(&pattern(2, 4096));
        assert_eq!(
            differs(&objects.piece(TAIL).expect("the tail"), &expected),
            None,
            "{store}"
        );
    }
}

/// A piece written, put and let go while another write into it looked at
/// the bucket: what that look read is of the older writing, and is not
/// held; the write looks again, so both writes are in the bucket.
#[test]
fn a_look_whose_tag_moved_meanwhile_is_not_held() {
    for (store, objects) in [
        ("appending", MemoryObjects::appending()),
        ("plain", MemoryObjects::default()),
        ("appending, held", MemoryObjects::appending_held()),
    ] {
        let objects = Arc::new(objects);
        let pool = BucketPool::new(
            Arc::new(Arc::clone(&objects)),
            Settings {
                request: Duration::from_millis(300),
                patience: Duration::from_secs(2),
                tails_kept: 0,
                ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
            },
        );
        pool.held_by(holding());
        pool.write(0, &pattern(1, 8192)).expect("written");
        pool.flush().expect("put and let go");
        let meanwhile = pool.clone();
        pool.while_looked(move || {
            meanwhile
                .write(8192, &pattern(3, 4096))
                .expect("written meanwhile");
            meanwhile.flush().expect("put and let go meanwhile");
        });
        pool.write(4096, &pattern(2, 4096)).expect("written");
        pool.flush().expect("put");
        let mut expected = pattern(1, 8192);
        expected[4096..].copy_from_slice(&pattern(2, 4096));
        expected.extend_from_slice(&pattern(3, 4096));
        assert_eq!(
            differs(&objects.piece(TAIL).expect("the tail"), &expected),
            None,
            "{store}"
        );
    }
}

/// A piece its writer said is written, read after a start while the bucket
/// answers it missing once, reads what the bucket has once it is there,
/// never zeros, on every store.
#[test]
fn a_piece_said_written_reads_its_bytes_never_zeros_while_missing() {
    for (store, objects) in [
        ("appending", MemoryObjects::appending()),
        ("plain", MemoryObjects::default()),
        ("appending, held", MemoryObjects::appending_held()),
    ] {
        let objects = Arc::new(objects);
        let started = |objects: &Arc<MemoryObjects>| {
            BucketPool::new(
                Arc::new(Arc::clone(objects)),
                Settings {
                    request: Duration::from_millis(300),
                    patience: Duration::from_secs(2),
                    tails_kept: 0,
                    ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
                },
            )
        };
        let before = started(&objects);
        before.write(0, &pattern(1, 8192)).expect("written");
        before.flush().expect("put");
        drop(before);
        let after = started(&objects);
        after.written(0, 8192);
        objects.missing_next(1);
        let mut read = vec![0; 8192];
        after.read(0, &mut read).expect("read once it is there");
        assert_eq!(differs(&read, &pattern(1, 8192)), None, "{store}");
    }
}

/// Writes a failed save left buffered in a place, let go of there, are never
/// put by a later flush: the bucket keeps what it had, on every store.
#[test]
fn writes_let_go_unwritten_are_never_put() {
    for (store, objects) in [
        ("appending", MemoryObjects::appending()),
        ("plain", MemoryObjects::default()),
        ("appending, held", MemoryObjects::appending_held()),
    ] {
        let objects = Arc::new(objects);
        let pool = BucketPool::new(
            Arc::new(Arc::clone(&objects)),
            Settings {
                tails_kept: 0,
                ..Settings::new("cluster/pool-a", 4 * SEGMENT, SEGMENT)
            },
        );
        pool.held_by(holding());
        pool.write(0, &pattern(1, 8192)).expect("written");
        pool.flush().expect("put");
        pool.write(4096, &pattern(2, 4096)).expect("buffered");
        pool.let_go_unwritten(0, SEGMENT);
        pool.flush().expect("nothing to put");
        assert_eq!(
            differs(&objects.piece(TAIL).expect("the tail"), &pattern(1, 8192)),
            None,
            "{store}: the bucket keeps what it had"
        );
        pool.write(8192, &pattern(3, 4096))
            .and_then(|()| pool.flush())
            .expect("written on after, on the tag kept");
    }
}
