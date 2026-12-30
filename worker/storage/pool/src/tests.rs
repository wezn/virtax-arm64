use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use crate::command::lock;
use crate::fake::{Fake, NGUID, Options, SHIFT, Trouble};
use crate::{Config, ConfigError, PoolError, PoolVolume, Target};

const BLOCK: u64 = 1 << SHIFT;

fn config(paths: Vec<SocketAddr>, connections: usize, timeout: Duration) -> Config {
    Config {
        target: Target {
            paths,
            subsystem: "nqn.2026-11.sh.boxd:virtax-fake".to_owned(),
            host_nqn: "nqn.2026-11.sh.boxd:host".to_owned(),
            host_id: [0x42; 16],
        },
        nguid: NGUID,
        connections,
        timeout,
    }
}

fn fake(options: Options, paths: usize) -> Fake {
    Fake::start(options, paths).expect("the fake target starts")
}

fn connect(f: &Fake, connections: usize, timeout: Duration) -> PoolVolume {
    PoolVolume::connect(&config(f.paths.clone(), connections, timeout)).expect("connects")
}

fn pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn until(within: Duration, what: impl Fn() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < within {
        if what() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    what()
}

fn dead_path() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").expect("binds");
    l.local_addr().expect("has an address")
}

#[test]
fn it_says_the_volume_size_and_block() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    assert_eq!(v.size(), 16 << 20);
    assert_eq!(v.block(), 512);
    assert_eq!(v.connections_up(), 2);
}

#[test]
fn what_is_written_and_flushed_reads_back_over_several_connections() {
    let f = fake(Options::default(), 2);
    let v = connect(&f, 3, Duration::from_secs(5));
    assert_eq!(v.connections_up(), 6);
    let data = pattern(1, 3 << 20);
    v.write(1 << 20, &data).expect("writes");
    v.flush().expect("flushes");
    assert!(f.state.flushes.load(Ordering::SeqCst) >= 1);
    let mut back = vec![0u8; data.len()];
    v.read(1 << 20, &mut back).expect("reads");
    assert!(back == data);
    assert!(f.disk(1 << 20, data.len()) == data);
    assert_eq!(f.state.largest_seen.load(Ordering::SeqCst), 1 << 20);
    assert_eq!(f.state.too_large.load(Ordering::SeqCst), 0);
}

#[test]
fn small_writes_go_in_the_capsule_and_larger_ones_after_a_transfer_request() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    for (i, len) in [512usize, 4096, 4608, 65_536 + 512, 200 << 10]
        .into_iter()
        .enumerate()
    {
        let at = (i as u64) << 20;
        let data = pattern(i as u64 + 7, len);
        v.write(at, &data).expect("writes");
        let mut back = vec![0u8; len];
        v.read(at, &mut back).expect("reads");
        assert!(back == data, "{len} bytes read back as written");
    }
}

#[test]
fn no_command_is_larger_than_the_controller_allows() {
    let f = fake(
        Options {
            mdts: 5,
            ..Options::default()
        },
        1,
    );
    let v = connect(&f, 2, Duration::from_secs(5));
    assert_eq!(v.largest_command(), 128 << 10);
    let data = pattern(3, 1 << 20);
    v.write(0, &data).expect("writes");
    let mut back = vec![0u8; data.len()];
    v.read(0, &mut back).expect("reads");
    assert!(back == data);
    assert_eq!(f.state.largest_seen.load(Ordering::SeqCst), 128 << 10);
    assert_eq!(f.state.too_large.load(Ordering::SeqCst), 0);
}

#[test]
fn a_connection_that_breaks_is_made_again_and_what_was_on_it_is_done() {
    let f = fake(Options::default(), 2);
    let v = connect(&f, 2, Duration::from_secs(5));
    let queues = f.state.queues.load(Ordering::SeqCst);
    f.trouble(20, Trouble::Kill);
    let (tx, rx) = mpsc::channel();
    let ops = 200u64;
    for i in 0..ops {
        let data: Arc<[u8]> = pattern(i, 64 << 10).into();
        let tx = tx.clone();
        v.write_then(i * (64 << 10), data, move |r| {
            let _ = tx.send(r);
        });
    }
    for _ in 0..ops {
        rx.recv_timeout(Duration::from_secs(10))
            .expect("every write finishes")
            .expect("every write succeeds");
    }
    for i in 0..ops {
        let mut back = vec![0u8; 64 << 10];
        v.read(i * (64 << 10), &mut back).expect("reads");
        assert!(back == pattern(i, 64 << 10));
    }
    assert!(until(Duration::from_secs(2), || v.connections_up() == 4));
    assert!(f.state.queues.load(Ordering::SeqCst) > queues);
}

#[test]
fn a_connection_killed_by_this_side_is_made_again() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    assert!(v.kill_connection(0));
    let data = pattern(9, 256 << 10);
    v.write(0, &data).expect("writes on the other connection");
    assert!(until(Duration::from_secs(2), || v.connections_up() == 2));
    let mut back = vec![0u8; data.len()];
    v.read(0, &mut back).expect("reads");
    assert!(back == data);
}

/// A transfer request of no bytes is refused as the target's fault: the
/// connection is made again and the write done on it, at once, not after the
/// command's timeout with nothing sent.
#[test]
fn a_transfer_request_of_no_bytes_ends_the_connection_and_the_write_is_done_again() {
    let f = fake(Options::default(), 1);
    let timeout = Duration::from_secs(10);
    let v = connect(&f, 1, timeout);
    f.trouble(1, Trouble::EmptyR2t);
    let data = pattern(31, 200 << 10);
    let start = Instant::now();
    v.write(0, &data)
        .expect("written on the connection made again");
    assert!(
        start.elapsed() < timeout / 2,
        "done at once, not after the timeout: {:?}",
        start.elapsed()
    );
    let mut back = vec![0u8; data.len()];
    v.read(0, &mut back).expect("reads");
    assert!(back == data);
}

#[test]
fn a_command_without_an_answer_is_given_up_after_the_timeout_and_tried_again() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_millis(300));
    f.trouble(1, Trouble::Stall);
    let start = Instant::now();
    let mut back = vec![0u8; 4096];
    v.read(0, &mut back).expect("the second try answers");
    assert!(start.elapsed() >= Duration::from_millis(300));
}

#[test]
fn a_refusal_that_may_be_retried_is_retried_and_one_that_may_not_is_returned() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    f.trouble(1, Trouble::Refuse(0x0082));
    let mut back = vec![0u8; 4096];
    v.read(0, &mut back).expect("the retry succeeds");
    f.trouble(1, Trouble::Refuse(0x0080 | (1 << 14)));
    match v.read(0, &mut back) {
        Err(PoolError::Refused(status)) => {
            assert_eq!(status.code(), 0x80);
            assert!(status.do_not_retry());
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn ranges_that_are_not_whole_blocks_inside_the_volume_are_refused_here() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    let mut b = vec![0u8; 100];
    assert!(matches!(
        v.read(0, &mut b),
        Err(PoolError::Unaligned { len: 100, .. })
    ));
    assert!(matches!(
        v.write(BLOCK + 1, &[0u8; 512]),
        Err(PoolError::Unaligned { .. })
    ));
    assert!(matches!(
        v.write_zeroes(v.size() - BLOCK, 2 * BLOCK),
        Err(PoolError::OutOfRange { .. })
    ));
    assert!(matches!(
        v.write(u64::MAX - 511, &[0u8; 512]),
        Err(PoolError::OutOfRange { .. })
    ));
    assert_eq!(f.state.largest_seen.load(Ordering::SeqCst), 0);
    v.read(0, &mut []).expect("nothing is read");
}

#[test]
fn zeroes_are_written_with_the_command_or_as_data_when_the_target_lacks_it() {
    for zeroes in [true, false] {
        let f = fake(
            Options {
                zeroes,
                ..Options::default()
            },
            1,
        );
        let v = connect(&f, 1, Duration::from_secs(5));
        v.write(0, &pattern(5, 3 << 20)).expect("writes");
        v.write_zeroes(BLOCK, (3 << 20) - 2 * BLOCK)
            .expect("zeroes");
        let mut back = vec![0u8; 3 << 20];
        v.read(0, &mut back).expect("reads");
        let first = pattern(5, 3 << 20);
        assert!(back[..512] == first[..512]);
        assert!(back[512..(3 << 20) - 512].iter().all(|&b| b == 0));
        assert!(back[(3 << 20) - 512..] == first[(3 << 20) - 512..]);
        assert_eq!(f.state.zeroes.load(Ordering::SeqCst) > 0, zeroes);
    }
}

#[test]
fn a_flush_goes_to_every_controller_that_took_writes_and_none_when_nothing_was_written() {
    let f = fake(Options::default(), 2);
    let v = connect(&f, 4, Duration::from_secs(5));
    v.flush().expect("flushes");
    assert_eq!(f.state.flushes.load(Ordering::SeqCst), 0);
    v.write(0, &pattern(1, 8 << 20)).expect("writes");
    v.flush().expect("flushes");
    let flushes = f.state.flushes.load(Ordering::SeqCst);
    assert!((1..=4).contains(&flushes));
    v.flush().expect("flushes");
    assert_eq!(f.state.flushes.load(Ordering::SeqCst), flushes);
}

/// A flush answers only once every flush asked before it has been answered:
/// a write made before it may be in one of those, and is safe only then.
#[test]
fn a_flush_answers_only_once_every_flush_asked_before_it_is_answered() {
    let f = fake(Options::default(), 1);
    let v = Arc::new(connect(&f, 1, Duration::from_secs(5)));
    v.write(0, &pattern(1, 4096)).expect("writes");
    f.state.hold_flushes.store(true, Ordering::SeqCst);
    let first = {
        let v = Arc::clone(&v);
        thread::spawn(move || v.flush())
    };
    assert!(until(Duration::from_secs(5), || f
        .state
        .flushes
        .load(Ordering::SeqCst)
        == 1));
    let (answered, answer) = mpsc::channel();
    let second = {
        let v = Arc::clone(&v);
        thread::spawn(move || answered.send(v.flush()).expect("told"))
    };
    assert!(
        answer.recv_timeout(Duration::from_millis(300)).is_err(),
        "a flush answers while one asked before it is not answered"
    );
    f.state.hold_flushes.store(false, Ordering::SeqCst);
    first.join().expect("the first").expect("flushes");
    answer
        .recv_timeout(Duration::from_secs(5))
        .expect("the second is answered")
        .expect("flushes");
    second.join().expect("the second");
}

#[test]
fn a_flush_after_losing_a_controller_that_took_writes_says_so_once() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(2));
    v.write(0, &pattern(1, 4096)).expect("writes");
    f.kill_admins();
    assert!(until(Duration::from_secs(8), || f
        .state
        .admins
        .load(Ordering::SeqCst)
        == 2
        && v.connections_up() == 2));
    assert!(matches!(v.flush(), Err(PoolError::Unflushed)));
    v.write(0, &pattern(1, 4096)).expect("writes again");
    v.flush().expect("flushes");
}

#[test]
fn when_no_connection_stays_up_waiting_commands_fail_after_the_timeout() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_millis(300));
    f.set_down(true);
    let start = Instant::now();
    let mut back = vec![0u8; 4096];
    match v.read(0, &mut back) {
        Err(PoolError::Unavailable(_)) => {}
        other => panic!("expected the target to be unavailable, got {other:?}"),
    }
    assert!(start.elapsed() < Duration::from_secs(5));
    f.set_down(false);
    assert!(until(Duration::from_secs(8), || v.connections_up() == 2));
    v.read(0, &mut back).expect("reads once the target is back");
}

#[test]
fn a_controller_whose_path_is_down_comes_up_on_the_next_path() {
    let f = fake(Options::default(), 1);
    let paths = vec![dead_path(), f.paths[0]];
    let v = PoolVolume::connect(&config(paths, 2, Duration::from_secs(1))).expect("connects");
    assert_eq!(f.state.admins.load(Ordering::SeqCst), 1);
    assert!(until(Duration::from_secs(3), || v.connections_up() == 4));
    assert_eq!(f.state.admins.load(Ordering::SeqCst), 2);
}

#[test]
fn connect_fails_when_no_path_answers_or_the_namespace_is_absent() {
    let err = PoolVolume::connect(&config(vec![dead_path()], 1, Duration::from_secs(1)))
        .expect_err("nothing answers");
    assert!(matches!(err, PoolError::Unreachable { .. }));
    let f = fake(Options::default(), 1);
    let mut c = config(f.paths.clone(), 1, Duration::from_secs(1));
    c.nguid = [0x07; 16];
    assert!(matches!(
        PoolVolume::connect(&c),
        Err(PoolError::NoNamespace(n)) if n == [0x07; 16]
    ));
    c.connections = 0;
    assert!(matches!(
        PoolVolume::connect(&c),
        Err(PoolError::Config(ConfigError::NoConnections))
    ));
}

#[test]
fn what_is_outstanding_when_the_last_clone_goes_ends_as_closed() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(30));
    f.trouble(1, Trouble::Stall);
    let (tx, rx) = mpsc::channel();
    v.read_then(0, 4096, move |r| {
        let _ = tx.send(r);
    });
    let other = v.clone();
    drop(v);
    thread::sleep(Duration::from_millis(50));
    assert!(rx.try_recv().is_err());
    drop(other);
    match rx.recv_timeout(Duration::from_secs(5)) {
        Ok(Err(PoolError::Closed)) => {}
        other => panic!("expected closed, got {other:?}"),
    }
}

#[test]
fn many_threads_share_one_volume() {
    let f = fake(Options::default(), 2);
    let v = connect(&f, 2, Duration::from_secs(5));
    thread::scope(|s| {
        for t in 0..16u64 {
            let v = v.clone();
            s.spawn(move || {
                for i in 0..20u64 {
                    let at = (t << 20) + ((i % 4) << 18);
                    let data = pattern(t * 100 + i, 64 << 10);
                    v.write(at, &data).expect("writes");
                    let mut back = vec![0u8; data.len()];
                    v.read(at, &mut back).expect("reads");
                    assert!(back == data);
                }
            });
        }
    });
}

#[test]
fn a_callback_may_wait_for_the_volume() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    v.write(0, &pattern(4, 8192)).expect("writes");
    let (tx, rx) = mpsc::channel();
    let inner = v.clone();
    v.read_then(0, 4096, move |first| {
        let mut second = vec![0u8; 4096];
        let again = inner.read(4096, &mut second).map(|()| second);
        let _ = tx.send((first, again));
    });
    let (first, second) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the callback finishes");
    let whole = pattern(4, 8192);
    assert!(first.expect("reads") == whole[..4096]);
    assert!(second.expect("reads inside the callback") == whole[4096..]);
}

#[test]
fn a_read_into_a_given_buffer_hands_that_buffer_back_and_a_shared_write_lets_go_of_its_bytes() {
    let f = fake(Options::default(), 2);
    let v = connect(&f, 2, Duration::from_secs(5));
    let size = 1 << 20;
    let data = bytes::Bytes::from(pattern(3, size));
    let ours = data.clone();
    let (tx, rx) = mpsc::channel();
    v.write_bytes_then(0, data.slice(..), move |r| {
        let _ = tx.send(r);
    });
    rx.recv_timeout(Duration::from_secs(10))
        .expect("the write finishes")
        .expect("the write succeeds");
    drop(data);
    assert!(
        ours.is_unique(),
        "the volume holds no share of the bytes once the write is done"
    );
    let buffer = vec![0u8; size];
    let at = buffer.as_ptr();
    let (tx, rx) = mpsc::channel();
    v.read_into_then(0, buffer, move |r| {
        let _ = tx.send(r);
    });
    let back = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the read finishes")
        .expect("the read succeeds");
    assert_eq!(
        back.as_ptr(),
        at,
        "the read is done into the buffer it was given"
    );
    assert!(back[..] == ours[..]);
}

#[test]
fn a_volume_made_larger_while_in_use_is_larger_once_refreshed_and_never_smaller() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    assert_eq!(v.size(), 16 << 20);
    let past = 20 << 20;
    assert!(
        matches!(
            v.write(past, &[7u8; 4096]),
            Err(PoolError::OutOfRange { .. })
        ),
        "the new room is not used before it is known"
    );

    f.resize(32 << 20);
    assert_eq!(v.refresh().expect("the target answers"), 32 << 20);
    assert_eq!(v.size(), 32 << 20);
    v.write(past, &[7u8; 4096])
        .expect("the new room takes writes");
    v.flush().expect("flushed");
    assert_eq!(f.disk(past as usize, 4096), vec![7u8; 4096]);

    f.resize(24 << 20);
    assert_eq!(
        v.refresh().expect("the target answers"),
        32 << 20,
        "a smaller size is not taken"
    );
    assert_eq!(v.size(), 32 << 20);
}

#[test]
fn a_connection_that_comes_back_to_a_larger_volume_is_taken_again() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    f.resize(32 << 20);
    f.kill_admins();
    assert!(
        until(Duration::from_secs(10), || v.size() == 32 << 20
            && v.connections_up() == 2),
        "the controller comes back and says the larger size: {} bytes, {} up",
        v.size(),
        v.connections_up()
    );
    v.write(20 << 20, &[9u8; 4096])
        .expect("the new room takes writes");
}

mod ana;

/// What a flat-out writer that flushes after each MiB gets, beside a second
/// writer that flushes every 20 ms, each Flush taking `VIRTAX_FLUSH_MICROS`
/// (1,000) to be answered: MB/s, and each writer's flush time.
#[test]
#[ignore = "a bench, run by hand"]
fn flushes_beside_another_writer_bench() {
    let micros: u64 = std::env::var("VIRTAX_FLUSH_MICROS")
        .ok()
        .and_then(|micros| micros.parse().ok())
        .unwrap_or(1000);
    let f = fake(
        Options {
            size: 256 << 20,
            ..Options::default()
        },
        1,
    );
    f.state.flush_micros.store(micros, Ordering::SeqCst);
    let v = Arc::new(connect(&f, 4, Duration::from_secs(5)));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let percentiles = |mut took: Vec<Duration>| {
        took.sort();
        let at = |p: usize| took[(took.len() * p / 100).min(took.len() - 1)];
        (took.len(), at(50), at(99))
    };
    let other = {
        let (v, stop) = (Arc::clone(&v), Arc::clone(&stop));
        thread::spawn(move || {
            let mut took = Vec::new();
            let block = pattern(2, 64 << 10);
            while !stop.load(Ordering::SeqCst) {
                v.write(200 << 20, &block).expect("writes");
                let asked = Instant::now();
                v.flush().expect("flushes");
                took.push(asked.elapsed());
                thread::sleep(Duration::from_millis(20));
            }
            took
        })
    };
    let block = pattern(1, 1 << 20);
    let began = Instant::now();
    let mut took = Vec::new();
    let mut at = 0u64;
    while began.elapsed() < Duration::from_secs(5) {
        v.write(at, &block).expect("writes");
        at = (at + (1 << 20)) % (128 << 20);
        let asked = Instant::now();
        v.flush().expect("flushes");
        took.push(asked.elapsed());
    }
    let seconds = began.elapsed().as_secs_f64();
    stop.store(true, Ordering::SeqCst);
    let (writes, p50, p99) = percentiles(took);
    let (others, o50, o99) = percentiles(other.join().expect("the other"));
    eprintln!(
        "BENCH flush {micros} us: writer {:.1} MB/s, flush p50 {p50:?} p99 {p99:?}; other writer's flush p50 {o50:?} p99 {o99:?} ({others} flushes)",
        writes as f64 / seconds
    );
}

/// A read the target answers as done with only part of its data is not
/// taken as done: the connection is given up, the read goes on as any on a
/// connection that broke, and what comes back is what was written.
#[test]
fn a_read_is_done_only_with_every_byte_it_reads() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(5));
    let data = pattern(7, 64 << 10);
    v.write(0, &data).expect("writes");
    f.trouble(1, Trouble::Short);
    let mut back = vec![0u8; data.len()];
    v.read(0, &mut back).expect("reads");
    assert!(back == data, "every byte read is the one written");
}

/// A target may grant the most queues NVMe allows, 65,536 of each: the
/// volume opens on it, with as many as it asked.
#[test]
fn a_target_that_grants_the_most_queues_is_taken() {
    let f = fake(
        Options {
            granted: 0xffff_ffff,
            ..Options::default()
        },
        1,
    );
    let v = connect(&f, 2, Duration::from_secs(5));
    let data = pattern(3, 8 << 10);
    v.write(0, &data).expect("writes");
    let mut back = vec![0u8; data.len()];
    v.read(0, &mut back).expect("reads");
    assert!(back == data);
}

/// A controller whose largest transfer is more than 64 bits can say sets no
/// limit this side can keep to: what is written reads back, in commands as
/// large as without a limit.
#[test]
fn a_largest_transfer_past_what_can_be_said_is_no_limit() {
    let f = fake(
        Options {
            mdts: 70,
            ..Options::default()
        },
        1,
    );
    let v = connect(&f, 1, Duration::from_secs(5));
    let data = pattern(5, 2 << 20);
    v.write(0, &data).expect("writes");
    let mut back = vec![0u8; data.len()];
    v.read(0, &mut back).expect("reads");
    assert!(back == data);
    assert_eq!(f.state.too_large.load(Ordering::SeqCst), 0);
}

/// A pool volume whose namespace lies past the first 1,024 active ones its
/// subsystem shows (NSID 2000, after 1,998 others) is found, as every
/// active list is asked for, each from the last NSID of the one before.
#[test]
fn a_volume_past_the_first_list_of_active_namespaces_is_found() {
    let f = fake(
        Options {
            second: true,
            second_at: 2000,
            others: (2..2000).collect(),
            ..Options::default()
        },
        1,
    );
    let mut sought = config(f.paths.clone(), 1, Duration::from_secs(5));
    sought.nguid = crate::fake::NGUID_2;
    let volume = PoolVolume::connect(&sought).expect("the volume is found past the first list");
    let data = pattern(7, BLOCK as usize);
    volume.write(0, &data).expect("a write");
    assert_eq!(f.disk_of(2000, 0, data.len()), data, "written to NSID 2000");
}

/// A namespace whose Identify the target refuses between the list and its
/// Identify (one removed meanwhile) is passed over: the volume after it is
/// found. Where the one sought is not among the rest, that refusal is said.
#[test]
fn a_namespace_whose_identify_is_refused_is_passed_over_unless_it_may_be_the_one_sought() {
    let options = || Options {
        second: true,
        second_at: 5,
        others: vec![3],
        identify_refused: vec![3],
        ..Options::default()
    };
    let f = fake(options(), 1);
    let mut sought = config(f.paths.clone(), 1, Duration::from_secs(5));
    sought.nguid = crate::fake::NGUID_2;
    PoolVolume::connect(&sought).expect("the volume past a refused namespace is found");
    let mut absent = config(f.paths.clone(), 1, Duration::from_secs(5));
    absent.nguid = [0x55; 16];
    assert!(
        PoolVolume::connect(&absent).is_err(),
        "a refused namespace may have been the one sought: not said found nor absent"
    );
}

/// Two writes answered on the two queues of one session, by two callers: the
/// first one's answer is held between its soiling the session and the
/// session's being put among the dirty ones. The second is answered, and a
/// flush asked after it sends a Flush to the session: it is answered only
/// once the target was asked to make the second write safe.
#[test]
fn a_flush_after_a_write_answered_on_another_queue_of_its_session_sends_a_flush() {
    let f = fake(Options::default(), 1);
    let v = Arc::new(connect(&f, 1, Duration::from_secs(5)));
    assert_eq!(v.connections_up(), 2, "one session, two queues");
    v.write(0, &pattern(1, BLOCK as usize)).expect("writes");
    v.flush().expect("flushes");
    let (reached, held) = mpsc::channel::<()>();
    let (go, gone) = mpsc::channel::<()>();
    *crate::command::lock(&v.shared().between_soil_and_dirty) = Some(Box::new(move || {
        let _ = reached.send(());
        let _ = gone.recv();
    }));
    let first = {
        let v = Arc::clone(&v);
        thread::spawn(move || v.write(BLOCK, &pattern(2, BLOCK as usize)))
    };
    held.recv_timeout(Duration::from_secs(5))
        .expect("the first write's answer is held between soiling and dirty");
    let (said, heard) = mpsc::channel();
    let second = {
        let v = Arc::clone(&v);
        let f = f.state.clone();
        thread::spawn(move || {
            v.write(4 * BLOCK, &pattern(3, BLOCK as usize))
                .expect("the second write, on the other queue");
            let before = f.flushes.load(Ordering::SeqCst);
            v.flush().expect("flushes");
            let _ = said.send(f.flushes.load(Ordering::SeqCst) - before);
        })
    };
    // The second write and its flush have a second to be answered while the
    // first's answer is held; then it goes on.
    let early = heard.recv_timeout(Duration::from_secs(1)).ok();
    let _ = go.send(());
    let sent = early.unwrap_or_else(|| {
        heard
            .recv_timeout(Duration::from_secs(5))
            .expect("the second write's flush is answered")
    });
    first.join().expect("joins").expect("the first write");
    second.join().expect("joins");
    assert!(
        sent >= 1,
        "the flush asked after the second write sends a Flush: {sent} sent{}",
        if early.is_some() {
            ", answered while the first write's answer was held"
        } else {
            ""
        }
    );
}

/// Two controllers on one path, both having taken writes; then the first's
/// connections are lost and its path goes silent, so that reaching it again
/// waits out its time. A flush, which must go to the first too, waits for
/// it; a read asked meanwhile, as a guest's of what is not on this side, is
/// carried by the other controller at once, not held behind that flush.
#[test]
fn a_read_goes_by_another_controller_while_a_flush_waits_for_its_own() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 2, Duration::from_secs(2));
    for at in 0..8u64 {
        v.write(at << 20, &pattern(at + 1, 4096)).expect("writes");
    }
    lock(&f.state.silent_paths).insert(0);
    assert!(v.kill_connection(0) && v.kill_connection(1));
    let flusher = v.clone();
    let flushed = thread::spawn(move || flusher.flush());
    thread::sleep(Duration::from_millis(100));
    let start = Instant::now();
    let mut back = vec![0u8; 4096];
    v.read(3 << 20, &mut back).expect("a read");
    assert_eq!(back, pattern(4, 4096), "it reads what was written");
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "it goes by the other controller at once: {:?}",
        start.elapsed()
    );
    lock(&f.state.silent_paths).clear();
    let _ = flushed.join();
}

/// A command the target never answers is given up after the timeout and
/// tried again, while the placing of what waits is held as a send the
/// target does not take holds it: the watch's checks wait on no send.
#[test]
fn a_command_without_an_answer_is_given_up_while_placing_is_held() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_millis(300));
    v.hold_drains(true);
    f.trouble(1, Trouble::Stall);
    let reader = v.clone();
    let (done, read) = mpsc::channel();
    thread::spawn(move || {
        let mut back = vec![0u8; 4096];
        let _ = done.send(reader.read(0, &mut back));
    });
    let answered = read.recv_timeout(Duration::from_secs(3));
    v.hold_drains(false);
    answered
        .expect("given up after the timeout, not held by the placing")
        .expect("the second try answers");
}

/// A flush passed over, its controller's path silent, while the volume is
/// closed under the drain that holds it: it is answered as Closed, at once,
/// never left waiting.
#[test]
fn a_flush_passed_over_while_the_volume_closes_is_answered_closed() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 2, Duration::from_secs(2));
    for at in 0..8u64 {
        v.write(at << 20, &pattern(at + 1, 4096)).expect("writes");
    }
    lock(&f.state.silent_paths).insert(0);
    assert!(v.kill_connection(0) && v.kill_connection(1));
    let (passed, held) = mpsc::channel();
    v.before_put_back(Box::new(move || {
        let _ = passed.send(());
        thread::sleep(Duration::from_millis(300));
    }));
    let flusher = v.clone();
    let (done, flushed) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(flusher.flush());
    });
    held.recv_timeout(Duration::from_secs(5))
        .expect("the flush is passed over");
    v.close_for_a_test();
    let answer = flushed.recv_timeout(Duration::from_secs(1));
    lock(&f.state.silent_paths).clear();
    assert!(
        matches!(answer, Ok(Err(PoolError::Closed))),
        "answered as Closed within a second: {answer:?}"
    );
}

#[test]
fn an_io_queue_keeps_the_volumes_time_for_a_send_and_waits_on_answers() {
    let f = fake(Options::default(), 1);
    let bound = Duration::from_secs(3);
    let wire = crate::wire::Wire::open(f.paths[0], bound).expect("the connection opens");
    let (stream, _) = wire.into_parts(bound).expect("its parts");
    assert_eq!(
        stream.write_timeout().expect("its send bound"),
        Some(bound),
        "a send waits no longer than the volume allows an answer"
    );
    assert_eq!(
        stream.read_timeout().expect("its read bound"),
        None,
        "its reader waits as long as an answer takes"
    );
}

#[test]
fn reads_and_writes_go_on_while_one_queue_stops_taking_what_is_sent() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(1));
    v.write(0, &pattern(9, 4096)).expect("writes");
    f.state.stall_next_data.store(true, Ordering::SeqCst);
    let (done, writes) = mpsc::channel();
    for writer in 0..32u64 {
        let (v, done) = (v.clone(), done.clone());
        thread::spawn(move || {
            for round in 0..2u64 {
                let at = ((writer * 2 + round) % 15 + 1) << 20;
                let _ = done.send(v.write(at, &pattern(writer * 2 + round, 1 << 20)));
            }
        });
    }
    drop(done);
    // A read of what is not on this side, the first a guest asks, while the
    // writes' data fills the stalled queue.
    thread::sleep(Duration::from_millis(200));
    let start = Instant::now();
    let mut back = vec![0u8; 4096];
    v.read(0, &mut back).expect("a read");
    assert_eq!(back, pattern(9, 4096), "it reads what was written");
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "it is answered within the volume's time and a little, not held by the stalled queue: {:?}",
        start.elapsed()
    );
    let mut answered = 0;
    while let Ok(write) = writes.recv_timeout(Duration::from_secs(10)) {
        write.expect("each write is done, again elsewhere if its queue stalled");
        answered += 1;
    }
    f.state.release_stall.store(true, Ordering::SeqCst);
    assert!(
        !f.state.stall_next_data.load(Ordering::SeqCst),
        "a queue stopped taking what it was sent"
    );
    assert_eq!(answered, 64, "every write is answered");
}

/// A send the target stops taking is cut by its bound inside a PDU; the
/// target reads again at once, as a slow one does, and other commands are
/// sent on the same queue while its socket is not shut yet. None of them
/// goes on the stream after the cut one: the target reads the stream to its
/// end and finds no PDU that runs on into another's bytes.
#[test]
fn a_send_cut_by_its_bound_is_followed_by_nothing_on_its_stream() {
    let f = fake(Options::default(), 1);
    let v = connect(&f, 1, Duration::from_secs(1));
    v.hold_overdue(true);
    // The target reads again just as the send is cut: room opens on the
    // stream while its socket is not shut yet.
    let state = Arc::clone(&f.state);
    v.after_a_failed_send(Some(Box::new(move || {
        state.release_stall.store(true, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(300));
    })));
    f.state.stall_next_data.store(true, Ordering::SeqCst);
    for writer in 0..48u64 {
        let v = v.clone();
        thread::spawn(move || {
            for round in 0..2u64 {
                let at = ((writer * 2 + round) % 15 + 1) << 20;
                let _ = v.write(at, &pattern(writer * 2 + round, 1 << 20));
            }
        });
    }
    // Small writes, each in its capsule, while the bursts fill the queue and
    // its send is cut: some land on the cut one's queue in the window.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for small in 0..8u64 {
        let (v, stop) = (v.clone(), Arc::clone(&stop));
        thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let _ = v.write(small << 12, &pattern(3, 4096));
            }
        });
    }
    let ended = until(Duration::from_secs(10), || {
        lock(&f.state.stalled_framed).is_some()
    });
    stop.store(true, Ordering::SeqCst);
    f.state.release_stall.store(true, Ordering::SeqCst);
    v.hold_overdue(false);
    v.after_a_failed_send(None);
    assert!(
        ended,
        "a send is cut by its bound, and the stalled stream ends"
    );
    assert_eq!(
        *lock(&f.state.stalled_framed),
        Some(true),
        "no PDU on the stream after the cut one runs into another's bytes"
    );
}

/// A command whose send is cut part way by the time a send may take (the
/// target taking nothing more on the connection) leaves the connection cut:
/// a later command on it, as the shutdown after a failed keep-alive, sends
/// nothing and is refused at once, so nothing is read by the target as the
/// rest of the cut one.
#[test]
fn a_connection_whose_send_was_cut_sends_nothing_more() {
    let f = fake(Options::default(), 1);
    f.state.mute_after_ic.store(true, Ordering::SeqCst);
    let mut wire =
        crate::wire::Wire::open(f.paths[0], Duration::from_millis(500)).expect("it opens");
    let larger_than_any_buffer = vec![0u8; 64 << 20];
    let cut = wire.command(
        crate::error::Step::KeepAlive,
        crate::pdu::Sqe::keep_alive(),
        &larger_than_any_buffer,
        None,
    );
    assert!(
        matches!(cut, Err(crate::error::Fault::TimedOut(_))),
        "the send is cut by its time: {cut:?}"
    );
    let start = Instant::now();
    let after = wire.command(
        crate::error::Step::Property,
        crate::pdu::Sqe::keep_alive(),
        &[],
        None,
    );
    f.state.mute_after_ic.store(false, Ordering::SeqCst);
    assert!(
        matches!(after, Err(crate::error::Fault::SendCut)),
        "refused, nothing sent: {after:?}"
    );
    assert!(
        start.elapsed() < Duration::from_millis(100),
        "at once, not after a send's or an answer's time: {:?}",
        start.elapsed()
    );
}
