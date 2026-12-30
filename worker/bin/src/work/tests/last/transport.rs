//! How fast a move's memory travels to the worker it moves to, through the
//! real senders and the real receiving worker, over its peer socket: pages
//! scattered one by one against the same bytes in one piece.

use super::*;
use crate::work::straight::{self, Run};

const PAGE: u64 = 4096;
const SENT: u64 = 20 * MIB;

/// A machine's memory to send from: every page holds bytes of its own, none
/// of them all zeros.
struct Patterned(Vec<u8>);

impl Patterned {
    fn new(size: u64) -> Arc<Self> {
        Arc::new(Self(
            (0..size)
                .map(|at| u8::try_from(at % 251).unwrap_or(0) | 1)
                .collect(),
        ))
    }
}

impl crate::memory::PagesOut for Patterned {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        let at = usize::try_from(at)?;
        into.copy_from_slice(&self.0[at..at + into.len()]);
        Ok(())
    }
}

/// `SENT` bytes as every other page, so that no two runs touch.
fn scattered() -> Vec<Run> {
    (0..SENT / PAGE)
        .map(|page| Run {
            at: page * 2 * PAGE,
            len: PAGE,
        })
        .collect()
}

fn contiguous() -> Vec<Run> {
    vec![Run { at: 0, len: SENT }]
}

fn peer_of(coming: &Coming) -> crate::peers::Client {
    let traced = virtax_program::telemetry::grpc::traced_channel(
        virtax_program::unix_channel(coming._directory.path().join("workers.sock")),
        crate::proto::METHODS,
        virtax_program::telemetry::grpc::always_traced,
    );
    crate::proto::workers_client::WorkersClient::with_interceptor(
        traced,
        virtax_cluster::proof::NodeProof::default().carry(),
    )
}

fn mb_per_s(bytes: u64, took: Duration) -> f64 {
    bytes as f64 / took.as_secs_f64() / 1e6
}

/// Sends a last and a later round, each as `SENT` bytes scattered page by
/// page and in one piece, and prints how fast each went.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: prints how fast a move's memory travels"]
async fn how_fast_a_moves_last_and_rounds_travel_scattered_against_in_one_piece() {
    let mut coming = coming().await;
    coming.sent().await;
    let shared = vec![peer_of(&coming)];
    let each: Vec<crate::peers::Client> =
        (0..straight::STREAMS).map(|_| peer_of(&coming)).collect();
    let memory = Patterned::new(64 * MIB);
    let mut figures = Vec::new();
    let one = straight::Takes::default();
    let packed = straight::Takes {
        runs: true,
        parts: false,
    };
    let parted = straight::Takes {
        runs: true,
        parts: true,
    };
    for (shape, runs, takes, peers) in [
        ("scattered, one run a chunk", scattered(), one, &shared),
        ("contiguous, one run a chunk", contiguous(), one, &shared),
        ("scattered, runs packed", scattered(), packed, &shared),
        ("contiguous, runs packed", contiguous(), packed, &shared),
        ("scattered, last in parts", scattered(), parted, &shared),
        ("contiguous, last in parts", contiguous(), parted, &shared),
        (
            "scattered, last in parts, a connection each",
            scattered(),
            parted,
            &each,
        ),
        (
            "contiguous, last in parts, a connection each",
            contiguous(),
            parted,
            &each,
        ),
    ] {
        let units = straight::units(&runs);
        let messages_hint = units.len();
        let started = Instant::now();
        let (sent, ready_us) = straight::send_last(
            peers,
            Arc::clone(&memory) as Arc<dyn crate::memory::PagesOut>,
            units.clone(),
            "m",
            vec![9, 9],
            takes,
            "",
            0,
            None,
        )
        .await
        .expect("the last is taken");
        let last_took = started.elapsed();
        assert_eq!(sent.data, SENT);
        let round = straight::send_round(
            peers,
            Arc::clone(&memory) as Arc<dyn crate::memory::PagesOut>,
            units,
            "m",
            1,
            "",
            takes.runs,
            "",
            0,
        )
        .await
        .expect("the round is held");
        assert_eq!(round.data, SENT);
        let laid = coming.memory.0.lock().unwrap().pages.clone();
        for unit in straight::units(&runs) {
            let at = usize::try_from(unit.at).unwrap();
            let len = usize::try_from(unit.len).unwrap();
            let found = laid
                .iter()
                .find(|((_, laid_at), _)| *laid_at == unit.at)
                .map(|(_, bytes)| bytes.as_slice());
            assert_eq!(
                found,
                Some(&memory.0[at..at + len]),
                "{shape}: the pages at {at} are laid as sent"
            );
        }
        coming.memory.0.lock().unwrap().pages.clear();
        figures.push(format!(
            "{shape}: units={messages_hint} last={last_took:?} ({:.0} MB/s, ready_us={ready_us}) round={:?} ({:.0} MB/s over {} calls)",
            mb_per_s(SENT, last_took),
            round.took,
            mb_per_s(SENT, round.took),
            straight::STREAMS,
        ));
    }
    for figure in &figures {
        eprintln!("FIGURES {figure}");
    }
    coming.end().await;
}

fn part_chunks(
    part: u32,
    parts: u32,
    state: Vec<u8>,
    pages: &[u64],
) -> Vec<crate::proto::LastChunk> {
    let mut chunks = vec![crate::proto::LastChunk {
        machine: "m".into(),
        state,
        part,
        parts,
        ..Default::default()
    }];
    chunks.extend(pages.iter().map(|page| crate::proto::LastChunk {
        at: page * PAGE,
        data: vec![u8::try_from(page % 200).unwrap_or(0) + 1; PAGE as usize].into(),
        ..Default::default()
    }));
    chunks
}

/// A last sent over several calls, its state on the first, is ready only
/// once every part is laid: the first part's call answers after the others,
/// and every page of every part is in the machine's memory then.
#[tokio::test]
async fn a_last_in_parts_is_ready_only_once_every_part_is_laid() {
    let mut coming = coming().await;
    coming.sent().await;
    let mut first = coming.client.clone();
    let parts = 3;
    let answered = tokio::spawn(async move {
        first
            .last(tokio_stream::iter(part_chunks(
                0,
                parts,
                vec![9, 9],
                &[10, 11],
            )))
            .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !answered.is_finished(),
        "the first part does not answer while the others are not laid"
    );
    for (part, pages) in [(1, [20, 21]), (2, [30, 31])] {
        coming
            .client
            .last(tokio_stream::iter(part_chunks(
                part,
                parts,
                Vec::new(),
                &pages,
            )))
            .await
            .expect("a part is laid");
    }
    tokio::time::timeout(Duration::from_secs(5), answered)
        .await
        .expect("the first part answers once the others are laid")
        .expect("the call ends")
        .expect("the last is ready");
    let laid = coming.memory.0.lock().unwrap().pages.clone();
    for page in [10u64, 11, 20, 21, 30, 31] {
        assert!(
            laid.iter().any(|((_, at), bytes)| *at == page * PAGE
                && bytes[0] == u8::try_from(page % 200).unwrap_or(0) + 1),
            "page {page} is laid"
        );
    }
    coming.end().await;
}

fn page_chunk(attempt: &str, first: bool, page: u64, byte: u8) -> crate::proto::PageChunk {
    crate::proto::PageChunk {
        machine: if first { "m".into() } else { String::new() },
        attempt: if first { attempt.into() } else { String::new() },
        round: 1,
        at: page * PAGE,
        data: vec![byte; PAGE as usize].into(),
        ..Default::default()
    }
}

async fn expect_attempt(coming: &mut Coming, attempt: &str) {
    coming
        .client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: attempt.into(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await
        .expect("the machine is expected under the new attempt");
}

fn laid_at(coming: &Coming, page: u64, byte: u8) -> bool {
    coming
        .memory
        .0
        .lock()
        .unwrap()
        .pages
        .iter()
        .any(|((_, at), bytes)| *at == page * PAGE && bytes.first() == Some(&byte))
}

/// A call of the move's pages naming an attempt other than the one the
/// machine is expected under is refused and lays nothing; one naming it is
/// laid.
#[tokio::test]
async fn pages_of_an_attempt_not_expected_are_not_laid() {
    let mut coming = coming().await;
    coming.sent().await;
    expect_attempt(&mut coming, "second").await;
    coming.sent().await;
    let refused = coming
        .client
        .pages(tokio_stream::iter(vec![page_chunk(
            "first", true, 40, 0x41,
        )]))
        .await;
    assert!(refused.is_err(), "the earlier attempt's call is refused");
    assert!(!laid_at(&coming, 40, 0x41), "and lays nothing");
    coming
        .client
        .pages(tokio_stream::iter(vec![page_chunk(
            "second", true, 41, 0x42,
        )]))
        .await
        .expect("the attempt expected is laid");
    assert!(laid_at(&coming, 41, 0x42));
    coming.end().await;
}

/// A call under way when the machine comes to be expected under another
/// attempt lays none of its chunks after that.
#[tokio::test]
async fn a_call_of_an_earlier_attempt_lays_nothing_once_another_is_expected() {
    let mut coming = coming().await;
    coming.sent().await;
    expect_attempt(&mut coming, "first").await;
    coming.sent().await;
    let (chunks, stream) = tokio::sync::mpsc::channel(4);
    let mut call = coming.client.clone();
    let held = tokio::spawn(async move {
        call.pages(tokio_stream::wrappers::ReceiverStream::new(stream))
            .await
    });
    chunks
        .send(page_chunk("first", true, 50, 0x51))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !laid_at(&coming, 50, 0x51) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first chunk is laid while its attempt is expected");
    expect_attempt(&mut coming, "second").await;
    let _ = chunks.send(page_chunk("first", false, 51, 0x52)).await;
    drop(chunks);
    let ended = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("the call ends")
        .expect("the call's task ends");
    assert!(ended.is_err(), "the earlier attempt's call fails");
    assert!(
        !laid_at(&coming, 51, 0x52),
        "and lays nothing once another attempt is expected"
    );
    coming.end().await;
}

/// A round-1 call of a move's attempt that is called off while the call is
/// still open lays nothing into the memory of the attempt expected next,
/// even once that attempt made its regions under the same memory name and
/// laid its round 0 there (03b1f89e laid it, over the newer page).
#[tokio::test]
async fn a_call_of_a_called_off_attempt_lays_nothing_into_the_next_attempts_memory() {
    let mut coming = coming().await;
    expect_attempt(&mut coming, "first").await;
    let (chunks, stream) = tokio::sync::mpsc::channel(4);
    let mut call = coming.client.clone();
    let held = tokio::spawn(async move {
        call.pages(tokio_stream::wrappers::ReceiverStream::new(stream))
            .await
    });
    chunks
        .send(page_chunk("first", true, 50, 0x51))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !laid_at(&coming, 50, 0x51) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first chunk is laid while its attempt is expected");
    coming
        .client
        .forget(crate::proto::ForgetRequest {
            attempt: "first".into(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("the call-off is answered");
    expect_attempt(&mut coming, "second").await;
    let mut round_0 = page_chunk("second", true, 51, 0x60);
    round_0.round = 0;
    coming
        .client
        .pages(tokio_stream::iter(vec![round_0]))
        .await
        .expect("the next attempt's round 0 is held");
    assert!(
        laid_at(&coming, 51, 0x60),
        "the next attempt's page is laid"
    );
    let _ = chunks.send(page_chunk("first", false, 51, 0x52)).await;
    drop(chunks);
    let ended = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("the call ends")
        .expect("the call's task ends");
    assert!(ended.is_err(), "the called-off attempt's call fails");
    assert!(
        !laid_at(&coming, 51, 0x52),
        "the called-off attempt's late chunk is not laid over the next attempt's page"
    );
    assert!(
        laid_at(&coming, 51, 0x60),
        "the next attempt's page stays as it sent it"
    );
    coming.end().await;
}

/// A call-off that comes while a chunk's write is stuck, as one stuck in the
/// kernel would be, holds no runtime thread behind it and revokes the attempt
/// at once: the rest of the stuck chunk's runs and the chunks queued behind it
/// are not laid; the next attempt is refused while that write lasts, makes no
/// region over the one it writes into, and lays its own once it is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_stuck_write_holds_nothing_behind_it_and_nothing_is_laid_after_its_attempt_is_called_off()
{
    let mut coming = coming().await;
    expect_attempt(&mut coming, "first").await;
    let gate: crate::work::tests::Gate =
        Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    {
        let mut module = coming.memory.0.lock().unwrap();
        module.gated_write = Some((60 * PAGE, Arc::clone(&gate)));
        let closed = Arc::clone(&gate);
        module.in_use = Some(Arc::new(move || !*closed.0.lock().unwrap()));
    }
    let (chunks, stream) = tokio::sync::mpsc::channel(4);
    let mut call = coming.client.clone();
    let held = tokio::spawn(async move {
        call.pages(tokio_stream::wrappers::ReceiverStream::new(stream))
            .await
    });
    let mut two_runs = page_chunk("first", true, 60, 0x61);
    let mut data = vec![0x61; PAGE as usize];
    data.extend(vec![0x52; PAGE as usize]);
    two_runs.data = data.into();
    two_runs.runs = vec![
        crate::proto::Run {
            at: 60 * PAGE,
            len: PAGE,
            zeros: false,
        },
        crate::proto::Run {
            at: 62 * PAGE,
            len: PAGE,
            zeros: false,
        },
    ];
    chunks.send(two_runs).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    chunks
        .send(page_chunk("first", false, 61, 0x62))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let bound = crate::work::laying::LAY_BOUND + Duration::from_secs(3);
    tokio::time::timeout(
        bound,
        coming.client.forget(crate::proto::ForgetRequest {
            attempt: "first".into(),
            machine: "m".into(),
            from: "worker-0".into(),
        }),
    )
    .await
    .expect("the call-off is answered within the bound, not when the write ends")
    .expect("the call-off is answered");
    let second = || crate::proto::ExpectRequest {
        position: 0,
        regions: Vec::new(),
        assets: false,
        attempt: "second".into(),
        machine: "m".into(),
        from: "worker-0".into(),
        built: None,
    };
    let refused = tokio::time::timeout(bound, coming.client.expect(second()))
        .await
        .expect("the next attempt is answered within the bound")
        .expect_err("the next attempt is refused while a chunk of the one before is written");
    assert!(
        refused.message().contains("still being written"),
        "it says why: {}",
        refused.message()
    );
    {
        let (open, opened) = &*gate;
        *open.lock().unwrap() = true;
        opened.notify_all();
    }
    drop(chunks);
    let ended = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("the stuck call ends")
        .expect("the call's task ends");
    assert!(ended.is_err(), "the stuck call is not held");
    let machine = MachineId::from("m");
    crate::work::laying::drained(&coming.shared.attempt_of(&machine))
        .await
        .expect("the original write finishes once the gate opens");
    assert!(
        !laid_at(&coming, 62, 0x52),
        "the stuck chunk's second run is not written once its attempt is called off"
    );
    assert!(
        !laid_at(&coming, 61, 0x62),
        "the chunk queued behind the stuck write is not laid once its attempt is called off"
    );
    coming
        .client
        .expect(second())
        .await
        .expect("once the write ends the next attempt is expected");
    // The background sweep removes the region before retiring its record.
    // A new round during that interval can still find the old region in use.
    tokio::time::timeout(Duration::from_secs(5), async {
        while coming
            .shared
            .left_over
            .lock()
            .unwrap()
            .get(&machine)
            .is_some_and(|entries| entries.iter().any(|entry| entry.kept.is_none()))
        {
            coming.shared.wake.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the old region is released after its final write");
    let mut round_0 = page_chunk("second", true, 62, 0x63);
    round_0.round = 0;
    coming
        .client
        .pages(tokio_stream::iter(vec![round_0]))
        .await
        .expect("the left-over region is free and the next attempt's round 0 is held");
    assert!(laid_at(&coming, 62, 0x63), "and laid");
    coming.end().await;
}

/// A part of an earlier attempt's last does not count as a part of the
/// last of the attempt expected now.
#[tokio::test]
async fn a_part_of_an_earlier_attempts_last_does_not_count_for_the_next() {
    let mut coming = coming().await;
    coming.sent().await;
    expect_attempt(&mut coming, "second").await;
    coming.sent().await;
    let mut stale = part_chunks(1, 2, Vec::new(), &[60]);
    stale[0].attempt = "first".into();
    assert!(
        coming.client.last(tokio_stream::iter(stale)).await.is_err(),
        "the earlier attempt's part is refused"
    );
    let mut first = part_chunks(0, 2, vec![9, 9], &[61]);
    first[0].attempt = "second".into();
    let mut call = coming.client.clone();
    let answered = tokio::spawn(async move { call.last(tokio_stream::iter(first)).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !answered.is_finished(),
        "part 0 of the attempt expected waits for its own other part"
    );
    let mut own = part_chunks(1, 2, Vec::new(), &[62]);
    own[0].attempt = "second".into();
    coming
        .client
        .last(tokio_stream::iter(own))
        .await
        .expect("its own part is laid");
    tokio::time::timeout(Duration::from_secs(5), answered)
        .await
        .expect("part 0 answers once its own part is laid")
        .expect("the call ends")
        .expect("the last is ready");
    coming.end().await;
}

/// A machine's memory whose every read waits, as a page put away waits on
/// the disk.
struct Slow(Arc<Patterned>);

impl crate::memory::PagesOut for Slow {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        std::thread::sleep(Duration::from_millis(200));
        self.0.read(at, into)
    }
}

/// A last whose memory reads wait (pages put away, read back from the disk)
/// leaves the runtime's threads to the worker's other work: the reads are
/// done off them, as the rounds' are, so a task of the worker's keeps its
/// pace while the last is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_last_whose_reads_wait_leaves_the_runtime_s_threads_to_other_work() {
    let mut coming = coming().await;
    coming.sent().await;
    let peers = vec![peer_of(&coming)];
    let memory = Arc::new(Slow(Patterned::new(8 * MIB)));
    let runs: Vec<Run> = (0..8)
        .map(|unit| Run {
            at: unit * MIB,
            len: MIB,
        })
        .collect();
    let units = straight::units(&runs);
    let sending = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let ticker = tokio::spawn({
        let sending = Arc::clone(&sending);
        async move {
            let mut last = Instant::now();
            let mut longest = Duration::ZERO;
            while sending.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
                longest = longest.max(last.elapsed());
                last = Instant::now();
            }
            longest
        }
    });
    let (sent, _) = straight::send_last(
        &peers,
        memory as Arc<dyn crate::memory::PagesOut>,
        units,
        "m",
        vec![9, 9],
        straight::Takes {
            runs: true,
            parts: true,
        },
        "",
        0,
        None,
    )
    .await
    .expect("the last is taken");
    sending.store(false, std::sync::atomic::Ordering::SeqCst);
    let longest = ticker.await.expect("the ticker ends");
    assert_eq!(sent.data, 8 * MIB);
    assert!(
        longest < Duration::from_millis(100),
        "the worker's other work waited {longest:?} for the last's reads"
    );
}

/// A machine's memory whose every read waits, counting the reads under way
/// and those begun.
struct Counted {
    inner: Arc<Patterned>,
    reading: std::sync::atomic::AtomicUsize,
    begun: std::sync::atomic::AtomicUsize,
}

impl crate::memory::PagesOut for Counted {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        self.begun.fetch_add(1, SeqCst);
        self.reading.fetch_add(1, SeqCst);
        std::thread::sleep(Duration::from_millis(200));
        let read = self.inner.read(at, into);
        self.reading.fetch_sub(1, SeqCst);
        read
    }
}

/// A last its deadline cuts short ends every read of its memory before it
/// answers: whoever then lets go of what it read is the last to hold it, and
/// no read begins after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_last_cut_short_by_its_deadline_reads_nothing_more_once_it_answers() {
    use std::sync::atomic::Ordering::SeqCst;
    let mut coming = coming().await;
    coming.sent().await;
    let peers = vec![peer_of(&coming)];
    let memory = Arc::new(Counted {
        inner: Patterned::new(8 * MIB),
        reading: Default::default(),
        begun: Default::default(),
    });
    let runs: Vec<Run> = (0..8)
        .map(|unit| Run {
            at: unit * MIB,
            len: MIB,
        })
        .collect();
    let sent = straight::send_last(
        &peers,
        Arc::clone(&memory) as Arc<dyn crate::memory::PagesOut>,
        straight::units(&runs),
        "m",
        vec![9, 9],
        straight::Takes {
            runs: true,
            parts: true,
        },
        "",
        0,
        Some(tokio::time::Instant::now() + Duration::from_millis(100)),
    )
    .await;
    assert!(
        sent.as_ref()
            .err()
            .is_some_and(|error| error.downcast_ref::<straight::Late>().is_some()),
        "the deadline cuts the last short: {sent:?}"
    );
    assert_eq!(
        memory.reading.load(SeqCst),
        0,
        "no read of its memory is under way once it answers"
    );
    let begun = memory.begun.load(SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(memory.begun.load(SeqCst), begun, "and none begins after");
}
