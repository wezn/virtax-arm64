use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use crate::{Config, PoolVolume, Target};

const OURS: u64 = 64 << 30;
const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;

const fn nibble(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        _ => c - b'a' + 10,
    }
}

fn logs() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("VIRTAX_LOG")
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_test_writer()
        .try_init();
}

/// What reaches the pool, from the environment: its first address, its
/// subsystem and this host's NQN and id, each named by the variable that
/// gives it when it is missing.
/// The NGUID the variable `name` gives, of a volume of the pool.
fn volume(name: &str) -> [u8; 16] {
    let text = std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("{name} is not set: this test needs the pool"));
    let hex: Vec<u8> = text.bytes().filter(|c| *c != b'-').collect();
    assert_eq!(hex.len(), 32, "{name} is a UUID");
    let mut id = [0u8; 16];
    for (o, pair) in id.iter_mut().zip(hex.as_chunks::<2>().0) {
        *o = (nibble(pair[0]) << 4) | nibble(pair[1]);
    }
    id
}

/// storage-2, the volume these tests write to.
fn storage_2() -> [u8; 16] {
    volume("VIRTAX_TRY_POOL_NGUID")
}

fn target() -> Target {
    let given = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| panic!("{name} is not set: this test needs the pool"))
    };
    let addr = given("VIRTAX_TRY_POOL_ADDR");
    let subsystem = given("VIRTAX_TRY_POOL_SUBSYSTEM");
    let host_nqn = given("VIRTAX_TRY_POOL_HOST_NQN");
    let host_id = given("VIRTAX_POOL_HOST_ID");
    let hex: Vec<u8> = host_id.bytes().filter(|c| *c != b'-').collect();
    assert_eq!(hex.len(), 32, "the host id is a UUID");
    let mut id = [0u8; 16];
    for (o, pair) in id.iter_mut().zip(hex.as_chunks::<2>().0) {
        *o = (nibble(pair[0]) << 4) | nibble(pair[1]);
    }
    let base = u32::from(
        addr.parse::<Ipv4Addr>()
            .expect("VIRTAX_TRY_POOL_ADDR is an IPv4 address"),
    );
    Target {
        paths: (0..16)
            .map(|i| SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from(base + i), 4420)))
            .collect(),
        subsystem,
        host_nqn,
        host_id: id,
    }
}

fn open(nguid: [u8; 16], connections: usize, first_path: usize) -> PoolVolume {
    let mut target = target();
    target.paths.rotate_left(first_path);
    let started = Instant::now();
    let v = PoolVolume::connect(&Config {
        target,
        nguid,
        connections,
        timeout: Duration::from_secs(10),
    })
    .expect("connects");
    println!(
        "connected {connections} controllers from path {first_path} in {:.1} ms: {} connections up, {} GiB in {}-byte blocks, largest command {} KiB",
        started.elapsed().as_secs_f64() * 1e3,
        v.connections_up(),
        v.size() >> 30,
        v.block(),
        v.largest_command() >> 10
    );
    v
}

fn ours(at: u64, len: u64) -> u64 {
    assert!(
        at + len <= OURS,
        "only storage-2 bytes [0, 64 GiB) are this test's"
    );
    at
}

fn pattern(seed: u64, at: u64, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (i, block) in out.chunks_mut(4096).enumerate() {
        let mut x = (seed ^ (at + i as u64 * 4096).wrapping_mul(0x9e37_79b9_7f4a_7c15)) | 1;
        for w in block.chunks_mut(8) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            w.copy_from_slice(&x.to_le_bytes()[..w.len()]);
        }
    }
    out
}

fn seed() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos() as u64)
}

#[test]
#[ignore = "needs the pool"]
fn identify_both_volumes() {
    logs();
    let target = target();
    let id =
        crate::identify(&target, target.paths[0], Duration::from_secs(10)).expect("identifies");
    let c = &id.controller;
    println!(
        "{}: controller {} {} firmware {}: queue depth {}, {} I/O queues given, mdts {}, write zeroes {} (largest {:?}), volatile cache {}, {} bytes in capsule, maxh2cdata {}",
        id.path,
        id.cntlid,
        c.model,
        c.firmware,
        (id.cap & 0xffff) + 1,
        id.queues,
        c.mdts,
        c.writes_zeroes(),
        id.largest_zeroes,
        c.volatile_cache,
        c.in_capsule(),
        id.max_h2c_data
    );
    for (name, nguid) in [
        ("storage-1", volume("VIRTAX_TRY_POOL_SECOND_NGUID")),
        ("storage-2", storage_2()),
    ] {
        let n = id
            .namespaces
            .iter()
            .find(|n| n.nguid == nguid)
            .expect("the subsystem shows the volume");
        println!(
            "{name}: namespace {}, {} GiB in {}-byte blocks",
            n.nsid,
            n.bytes() >> 30,
            1u64 << n.block_shift
        );
        let v = open(nguid, 2, 0);
        assert_eq!(v.size(), n.bytes());
        assert_eq!(v.connections_up(), 4);
    }
}

#[test]
#[ignore = "needs the pool"]
fn writes_flush_and_read_back_over_several_connections() {
    logs();
    let seed = seed();
    let base = ours(0, GIB);
    let v = open(storage_2(), 8, 0);
    let started = Instant::now();
    thread::scope(|s| {
        for t in 0..16u64 {
            let v = v.clone();
            s.spawn(move || {
                for i in 0..16u64 {
                    let at = base + (t * 16 + i) * 2 * MIB;
                    v.write(at, &pattern(seed, at, MIB as usize))
                        .expect("writes 1 MiB");
                    let small = at + MIB;
                    v.write(small, &pattern(seed, small, 4096))
                        .expect("writes 4 KiB");
                }
            });
        }
    });
    v.flush().expect("flushes");
    println!(
        "wrote 256 x 1 MiB and 256 x 4 KiB from 16 threads over {} connections and flushed in {:.0} ms",
        v.connections_up(),
        started.elapsed().as_secs_f64() * 1e3
    );
    drop(v);
    let other = open(storage_2(), 4, 8);
    let mut bad = 0;
    for n in 0..256u64 {
        let at = base + n * 2 * MIB;
        let mut back = vec![0u8; MIB as usize + 4096];
        other.read(at, &mut back).expect("reads");
        bad += usize::from(back[..MIB as usize] != pattern(seed, at, MIB as usize)[..]);
        bad += usize::from(back[MIB as usize..] != pattern(seed, at + MIB, 4096)[..]);
    }
    println!("read every write back through other controllers on other paths: {bad} of 512 differ");
    assert_eq!(bad, 0);
}

#[test]
#[ignore = "needs the pool"]
fn a_connection_killed_mid_run_is_made_again_and_the_io_completes() {
    logs();
    let seed = seed();
    let base = ours(GIB, GIB);
    let v = open(storage_2(), 2, 2);
    let total = 512u64;
    let size = 256 << 10;
    let (tx, rx) = mpsc::channel();
    let started = Instant::now();
    for i in 0..total {
        let at = base + i * size;
        let tx = tx.clone();
        let data: Arc<[u8]> = pattern(seed, at, size as usize).into();
        v.write_then(at, data, move |r| {
            let _ = tx.send(r);
        });
    }
    let mut done = 0u64;
    let mut killed = Vec::new();
    while done < total {
        rx.recv_timeout(Duration::from_secs(60))
            .expect("every write finishes")
            .expect("every write succeeds");
        done += 1;
        if done == 64 {
            for lane in [0, 2] {
                if v.kill_connection(lane) {
                    killed.push(lane);
                }
            }
            println!(
                "{:.0} ms: {done} of {total} writes done, killed connections {killed:?} with commands on them",
                started.elapsed().as_secs_f64() * 1e3
            );
        }
    }
    println!(
        "{:.0} ms: all {total} writes of 256 KiB done",
        started.elapsed().as_secs_f64() * 1e3
    );
    assert_eq!(killed, vec![0, 2]);
    let back_up = Instant::now();
    while v.connections_up() < 4 && back_up.elapsed() < Duration::from_secs(10) {
        thread::sleep(Duration::from_millis(10));
    }
    println!("{} connections up again", v.connections_up());
    assert_eq!(v.connections_up(), 4);
    v.flush().expect("flushes");
    let (tx, rx) = mpsc::channel();
    for i in 0..total {
        let at = base + i * size;
        let tx = tx.clone();
        v.read_then(at, size as usize, move |r| {
            let _ = tx.send((at, r));
        });
        if i == 100 {
            assert!(v.kill_connection(1));
            println!("killed connection 1 during the reads");
        }
    }
    let mut bad = 0;
    for _ in 0..total {
        let (at, r) = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("every read finishes");
        let back = r.expect("every read succeeds");
        bad += usize::from(back != pattern(seed, at, size as usize));
    }
    println!("read all {total} back: {bad} differ");
    assert_eq!(bad, 0);
}

#[test]
#[ignore = "needs the pool"]
fn commands_over_1_mib_are_split() {
    logs();
    let seed = seed();
    let at = ours(2 * GIB, 16 * MIB);
    let v = open(storage_2(), 2, 4);
    assert!(v.largest_command() <= MIB);
    let data = pattern(seed, at, (16 * MIB) as usize);
    v.write(at, &data).expect("writes 16 MiB in one call");
    v.flush().expect("flushes");
    let mut back = vec![0u8; data.len()];
    v.read(at, &mut back).expect("reads 16 MiB in one call");
    assert!(back == data);
    println!(
        "wrote and read back 16 MiB in single calls, as commands of at most {} KiB, on {} connections",
        v.largest_command() >> 10,
        v.connections_up()
    );
    v.write_zeroes(at + MIB, 14 * MIB).expect("zeroes 14 MiB");
    v.flush().expect("flushes");
    v.read(at, &mut back).expect("reads");
    let mib = MIB as usize;
    assert!(back[..mib] == data[..mib]);
    assert!(back[mib..15 * mib].iter().all(|&b| b == 0));
    assert!(back[15 * mib..] == data[15 * mib..]);
    println!("zeroed the middle 14 MiB and read it back as zeroes");
    assert_eq!(v.connections_up(), 4);
}
