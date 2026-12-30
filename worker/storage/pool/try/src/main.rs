use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};
use virtax_pool::{Config, PoolVolume, Target};

#[derive(Parser)]
#[command(
    about = "Identify a pool's target and measure a pool volume with virtax's own NVMe over TCP client"
)]
struct Cli {
    #[command(flatten)]
    target: TargetArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args, Clone)]
struct TargetArgs {
    #[arg(
        long,
        global = true,
        help = "the first path of the target; or give each with --path"
    )]
    addr: Option<Ipv4Addr>,
    #[arg(long, global = true, default_value_t = 4420)]
    port: u16,
    #[arg(
        long,
        global = true,
        default_value_t = 16,
        help = "paths to use, counting up from --addr"
    )]
    paths: u8,
    #[arg(
        long = "path",
        global = true,
        help = "a path of the target as ADDRESS:PORT, once for each; with it --addr, --port and --paths are not read"
    )]
    path: Vec<SocketAddr>,
    #[arg(long, global = true, help = "the target's subsystem NQN")]
    subsystem: Option<String>,
    #[arg(
        long,
        global = true,
        help = "the NQN this host is known to the target by"
    )]
    host_nqn: Option<String>,
    #[arg(long, global = true)]
    host_id: Option<String>,
    #[arg(long, global = true, default_value_t = 10, help = "seconds")]
    timeout: u64,
}

const MOST_SECONDS: f64 = 10.0;
const MOST_BYTES: u64 = 16 << 30;

#[derive(Subcommand)]
enum Command {
    Identify {
        #[arg(long, help = "only the first this many paths")]
        only: Option<usize>,
    },
    Bench {
        #[arg(long)]
        nguid: String,
        #[arg(long, value_enum)]
        op: Op,
        #[arg(
            long,
            value_enum,
            help = "where each I/O goes; random up to 4 KiB and sequential above it, unless given"
        )]
        pattern: Option<Pattern>,
        #[arg(long, value_parser = size)]
        bs: u64,
        #[arg(long, default_value_t = 4)]
        connections: usize,
        #[arg(long, default_value_t = 64, help = "commands kept outstanding")]
        depth: usize,
        #[arg(
            long,
            default_value_t = 3.0,
            help = "at most 10 without --over-the-limit"
        )]
        seconds: f64,
        #[arg(long, value_parser = size, help = "first byte of the area used")]
        area: u64,
        #[arg(long, value_parser = size)]
        area_len: u64,
        #[arg(
            long,
            value_parser = size,
            default_value = "2g",
            help = "stop after moving this much; at most 16g without --over-the-limit"
        )]
        max: u64,
        #[arg(
            long,
            help = "allow a run longer than 10 seconds or larger than 16 GiB on the shared storage network"
        )]
        over_the_limit: bool,
    },
    #[command(
        about = "How long one read and one write take: random and sequential, at each depth given, in one area of the volume"
    )]
    Latency {
        #[arg(long)]
        nguid: String,
        #[arg(long, default_value_t = 1)]
        connections: usize,
        #[arg(long, value_parser = size, help = "first byte of the area used")]
        area: u64,
        #[arg(long, value_parser = size)]
        area_len: u64,
        #[arg(long, value_parser = size, default_value = "4k", help = "the size of a random I/O")]
        small: u64,
        #[arg(long, value_parser = size, default_value = "128k", help = "the size of a sequential I/O")]
        large: u64,
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "1",
            help = "commands kept outstanding, one run for each"
        )]
        depth: Vec<usize>,
        #[arg(
            long,
            default_value_t = 5.0,
            help = "seconds for each run; at most 10 without --over-the-limit"
        )]
        seconds: f64,
        #[arg(
            long,
            help = "write as well: the whole area is written first, with bytes that do not compress; then, for each depth, a random and a sequential write run, one write-and-flush run, and the reads. The area is left as zeros at the end, also when a run fails. Without it only reads are made, and an area never written reads faster than one that holds data"
        )]
        write: bool,
        #[arg(
            long,
            help = "allow runs longer than 10 seconds or an area larger than 16 GiB on the shared storage network"
        )]
        over_the_limit: bool,
    },
}

#[derive(Clone, Copy, ValueEnum, PartialEq, Eq)]
enum Op {
    Read,
    Write,
    #[value(help = "a write and then a flush, timed as one")]
    WriteFlush,
}

#[derive(Clone, Copy, ValueEnum, PartialEq, Eq)]
enum Pattern {
    Random,
    Sequential,
}

fn size(s: &str) -> Result<u64, String> {
    let lower = s.trim().to_ascii_lowercase();
    let (digits, unit) = match lower.as_bytes().last() {
        Some(b'k') => (&lower[..lower.len() - 1], 1u64 << 10),
        Some(b'm') => (&lower[..lower.len() - 1], 1 << 20),
        Some(b'g') => (&lower[..lower.len() - 1], 1 << 30),
        Some(b't') => (&lower[..lower.len() - 1], 1 << 40),
        _ => (lower.as_str(), 1),
    };
    let n: u64 = digits.parse().map_err(|e| format!("{s}: {e}"))?;
    n.checked_mul(unit).ok_or_else(|| format!("{s}: too large"))
}

fn uuid(s: &str) -> Result<[u8; 16]> {
    let hex: Vec<u8> = s.bytes().filter(|c| *c != b'-').collect();
    if hex.len() != 32 {
        bail!("{s}: not a UUID");
    }
    let mut out = [0u8; 16];
    for (o, pair) in out.iter_mut().zip(hex.as_chunks::<2>().0) {
        let text = std::str::from_utf8(pair).context("not hexadecimal")?;
        *o = u8::from_str_radix(text, 16).with_context(|| s.to_owned())?;
    }
    Ok(out)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn kib(b: Option<u64>) -> String {
    b.map_or_else(|| "no limit".to_owned(), |b| format!("{} KiB", b >> 10))
}

impl TargetArgs {
    fn target(&self) -> Result<Target> {
        let host_id = self.host_id.as_deref().context("--host-id is required")?;
        let paths = match (self.path.is_empty(), self.addr) {
            (false, _) => self.path.clone(),
            (true, Some(addr)) => (0..u32::from(self.paths))
                .map(|i| {
                    SocketAddr::V4(SocketAddrV4::new(
                        Ipv4Addr::from(u32::from(addr) + i),
                        self.port,
                    ))
                })
                .collect(),
            (true, None) => bail!("--addr or --path is required"),
        };
        Ok(Target {
            paths,
            subsystem: self.subsystem.clone().context("--subsystem is required")?,
            host_nqn: self.host_nqn.clone().context("--host-nqn is required")?,
            host_id: uuid(host_id)?,
        })
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout)
    }
}

fn identify(t: &TargetArgs, only: Option<usize>) -> Result<()> {
    let target = t.target()?;
    let paths = only.unwrap_or(target.paths.len()).min(target.paths.len());
    for &path in &target.paths[..paths] {
        let start = Instant::now();
        let id = virtax_pool::identify(&target, path, t.timeout())?;
        let c = &id.controller;
        println!(
            "{path}: controller {} in {:.1} ms: {} {} firmware {}",
            id.cntlid,
            start.elapsed().as_secs_f64() * 1e3,
            c.model,
            c.serial,
            c.firmware
        );
        println!(
            "  queue depth {}, I/O queues given {}, mdts {} (largest transfer {}), write zeroes {} (largest {}), volatile cache {}, {} bytes in capsule, cpda {}, maxh2cdata {}",
            (id.cap & 0xffff) + 1,
            id.queues,
            c.mdts,
            kib(id.largest_transfer),
            c.writes_zeroes(),
            kib(id.largest_zeroes),
            c.volatile_cache,
            c.in_capsule(),
            id.cpda,
            id.max_h2c_data
        );
        for n in &id.namespaces {
            println!(
                "  namespace {}: nguid {}, {} GiB in {}-byte blocks",
                n.nsid,
                hex(&n.nguid),
                n.bytes() >> 30,
                1u64 << n.block_shift
            );
        }
    }
    Ok(())
}

struct Bench {
    op: Op,
    pattern: Pattern,
    bs: u64,
    depth: usize,
    seconds: f64,
    area: u64,
    area_len: u64,
    max: u64,
}

/// What one run measured: each command's time, sorted.
struct Measured {
    what: String,
    took: f64,
    bytes: u64,
    latencies: Vec<Duration>,
    failed: u64,
}

impl Measured {
    /// The time under which the share `p` of the commands were answered, in
    /// microseconds.
    fn at(&self, p: f64) -> f64 {
        let last = self.latencies.len().saturating_sub(1);
        let rank = (self.latencies.len() as f64 * p).ceil() as usize;
        self.latencies
            .get(rank.saturating_sub(1).min(last))
            .map_or(0.0, |d| d.as_secs_f64() * 1e6)
    }

    fn mean(&self) -> f64 {
        match self.latencies.len() {
            0 => 0.0,
            n => {
                self.latencies
                    .iter()
                    .map(Duration::as_secs_f64)
                    .sum::<f64>()
                    * 1e6
                    / n as f64
            }
        }
    }

    fn line(&self) -> String {
        format!(
            "{}: {} ops in {:.2} s = {:.0} ops/s, {:.1} MB/s; latency us min {:.0} mean {:.0} p50 {:.0} p90 {:.0} p99 {:.0} p99.9 {:.0} max {:.0}; failed {}",
            self.what,
            self.latencies.len(),
            self.took,
            self.latencies.len() as f64 / self.took,
            self.bytes as f64 / self.took / 1e6,
            self.at(0.0),
            self.mean(),
            self.at(0.5),
            self.at(0.9),
            self.at(0.99),
            self.at(0.999),
            self.at(1.0),
            self.failed
        )
    }
}

/// `len` bytes that do not compress, the same for a seed.
fn noise(len: u64, mut seed: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(len as usize);
    while (bytes.len() as u64) < len {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        bytes.extend_from_slice(&seed.to_le_bytes());
    }
    bytes.truncate(len as usize);
    bytes
}

fn bench(volume: &PoolVolume, b: &Bench) -> Result<()> {
    let measured = measure(volume, b)?;
    println!("{}", measured.line());
    match measured.failed {
        0 => Ok(()),
        n => bail!("{n} commands failed"),
    }
}

fn measure(volume: &PoolVolume, b: &Bench) -> Result<Measured> {
    if b.bs == 0 {
        bail!("an I/O of no bytes");
    }
    let slots = b.area_len / b.bs;
    if slots == 0 {
        bail!("the area is smaller than one I/O");
    }
    if b.area
        .checked_add(b.area_len)
        .is_none_or(|end| end > volume.size())
    {
        bail!("the area reaches past the end of the volume");
    }
    let data: Arc<[u8]> = noise(b.bs, 0x2545_f491_4f6c_dd1d).into();
    let moved = AtomicU64::new(0);
    let failed = AtomicU64::new(0);
    let latencies = Mutex::new(Vec::<Duration>::new());
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    let deadline = start + Duration::from_secs_f64(b.seconds);
    std::thread::scope(|s| {
        for worker in 0..b.depth {
            let (moved, failed, latencies, stop, data) =
                (&moved, &failed, &latencies, &stop, data.clone());
            s.spawn(move || {
                let mut buf = vec![0u8; b.bs as usize];
                let mut mine = Vec::new();
                let mut written = data.to_vec();
                let mut count = (worker as u64) << 48;
                let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (worker as u64 + 1);
                let mut next = worker as u64;
                while !stop.load(Ordering::Relaxed)
                    && Instant::now() < deadline
                    && moved.load(Ordering::Relaxed) < b.max
                {
                    let slot = match b.pattern {
                        Pattern::Random => {
                            seed ^= seed << 13;
                            seed ^= seed >> 7;
                            seed ^= seed << 17;
                            seed % slots
                        }
                        Pattern::Sequential => {
                            let slot = next % slots;
                            next += b.depth as u64;
                            slot
                        }
                    };
                    // No two writes are of the same bytes.
                    count += 1;
                    if let Some(stamp) = written.first_chunk_mut::<8>() {
                        *stamp = count.to_le_bytes();
                    }
                    let at = b.area + slot * b.bs;
                    let began = Instant::now();
                    let r = match b.op {
                        Op::Read => volume.read(at, &mut buf),
                        Op::Write => volume.write(at, &written),
                        Op::WriteFlush => volume.write(at, &written).and_then(|()| volume.flush()),
                    };
                    match r {
                        Ok(()) => {
                            mine.push(began.elapsed());
                            moved.fetch_add(b.bs, Ordering::Relaxed);
                        }
                        Err(e) => {
                            eprintln!("{e}");
                            failed.fetch_add(1, Ordering::Relaxed);
                            stop.store(true, Ordering::Relaxed);
                        }
                    }
                }
                if let Ok(mut all) = latencies.lock() {
                    all.extend(mine);
                }
            });
        }
    });
    let took = start.elapsed().as_secs_f64();
    if b.op != Op::Read {
        volume.flush()?;
    }
    let mut lat = latencies.into_inner().unwrap_or_default();
    lat.sort();
    Ok(Measured {
        what: format!(
            "{} {} {} KiB, {} outstanding",
            match b.pattern {
                Pattern::Random => "random",
                Pattern::Sequential => "sequential",
            },
            match b.op {
                Op::Read => "read",
                Op::Write => "write",
                Op::WriteFlush => "write and flush",
            },
            b.bs >> 10,
            b.depth
        ),
        took,
        bytes: moved.load(Ordering::Relaxed),
        latencies: lat,
        failed: failed.load(Ordering::Relaxed),
    })
}

/// Writes the whole area once, in order, with bytes that do not compress, so
/// that what is read afterwards is data the target holds.
fn fill(volume: &PoolVolume, area: u64, area_len: u64, bs: u64) -> Result<()> {
    let slots = area_len / bs;
    let next = AtomicU64::new(0);
    let failed = Mutex::new(None::<String>);
    let start = Instant::now();
    std::thread::scope(|s| {
        for worker in 0..4u64 {
            let (next, failed) = (&next, &failed);
            s.spawn(move || {
                let mut data = noise(bs, 0x9e37_79b9_7f4a_7c15 ^ (worker + 1));
                loop {
                    let slot = next.fetch_add(1, Ordering::Relaxed);
                    if slot >= slots || failed.lock().is_ok_and(|failed| failed.is_some()) {
                        return;
                    }
                    if let Some(stamp) = data.first_chunk_mut::<8>() {
                        *stamp = slot.to_le_bytes();
                    }
                    if let Err(error) = volume.write(area + slot * bs, &data)
                        && let Ok(mut failed) = failed.lock()
                    {
                        *failed = Some(error.to_string());
                        return;
                    }
                }
            });
        }
    });
    if let Some(error) = failed.into_inner().unwrap_or_default() {
        bail!("the area was not written whole: {error}");
    }
    volume.flush()?;
    let took = start.elapsed().as_secs_f64();
    println!(
        "the area written whole: {} MiB in {:.1} s = {:.1} MB/s",
        (slots * bs) >> 20,
        took,
        (slots * bs) as f64 / took / 1e6
    );
    Ok(())
}

/// What a latency run is asked: the area, the two sizes, the depths, how long
/// each run takes, and whether it writes.
struct Asked<'a> {
    area: u64,
    area_len: u64,
    small: u64,
    large: u64,
    depths: &'a [usize],
    seconds: f64,
    write: bool,
}

fn latency(volume: &PoolVolume, asked: &Asked<'_>) -> Result<()> {
    if asked
        .area
        .checked_add(asked.area_len)
        .is_none_or(|end| end > volume.size())
    {
        bail!("the area reaches past the end of the volume");
    }
    let block = u64::from(volume.block());
    for (name, bytes) in [("--small", asked.small), ("--large", asked.large)] {
        if bytes == 0 || !bytes.is_multiple_of(block) {
            bail!("{name} is whole blocks of {block} bytes, and at least one");
        }
    }
    if asked.large > asked.area_len
        || !asked.area_len.is_multiple_of(asked.large)
        || !asked.large.is_multiple_of(asked.small)
    {
        bail!(
            "the area is a whole number of --large, and --large a whole number of --small: every byte a run writes is then written first and left as zeros at the end"
        );
    }
    println!(
        "the area: {} MiB from byte {} (the volume holds {} GiB)",
        asked.area_len >> 20,
        asked.area,
        volume.size() >> 30
    );
    let run = |op: Op, pattern: Pattern, bs: u64, depth: usize| -> Result<()> {
        bench(
            volume,
            &Bench {
                op,
                pattern,
                bs,
                depth,
                seconds: asked.seconds,
                area: asked.area,
                area_len: asked.area_len,
                max: u64::MAX,
            },
        )
    };
    let reads = || -> Result<()> {
        for &depth in asked.depths {
            run(Op::Read, Pattern::Random, asked.small, depth)?;
            run(Op::Read, Pattern::Sequential, asked.large, depth)?;
        }
        Ok(())
    };
    if !asked.write {
        println!(
            "reads only: an area that was never written reads faster than one that holds data"
        );
        return reads();
    }
    let measured = fill(volume, asked.area, asked.area_len, asked.large).and_then(|()| {
        for &depth in asked.depths {
            run(Op::Write, Pattern::Random, asked.small, depth)?;
            run(Op::Write, Pattern::Sequential, asked.large, depth)?;
        }
        run(Op::WriteFlush, Pattern::Random, asked.small, 1)?;
        reads()
    });
    let cleared = clear(volume, asked.area, asked.area_len, asked.large);
    if let (Err(_), Err(error)) = (&measured, &cleared) {
        eprintln!("the area was not left as zeros: {error:#}");
    }
    measured.and(cleared)
}

/// Leaves the area as zeros, as a volume's unwritten part reads: by the
/// target's own command for it where it has one, by writing zeros where not.
fn clear(volume: &PoolVolume, area: u64, area_len: u64, bs: u64) -> Result<()> {
    let start = Instant::now();
    let zeros = vec![0u8; bs as usize];
    let mut by_command = true;
    for slot in 0..area_len / bs {
        let at = area + slot * bs;
        if by_command && volume.write_zeroes(at, bs).is_err() {
            by_command = false;
        }
        if !by_command {
            volume.write(at, &zeros)?;
        }
    }
    volume.flush()?;
    println!(
        "the area left as zeros ({}) in {:.1} s",
        match by_command {
            true => "by the target's write zeroes",
            false => "by writing zeros",
        },
        start.elapsed().as_secs_f64()
    );
    Ok(())
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Identify { only } => identify(&cli.target, only),
        Command::Bench {
            nguid,
            op,
            pattern,
            bs,
            connections,
            depth,
            seconds,
            area,
            area_len,
            max,
            over_the_limit,
        } => {
            if !over_the_limit && (seconds > MOST_SECONDS || max > MOST_BYTES) {
                bail!(
                    "a run on the shared storage network is at most {MOST_SECONDS} seconds and {} GiB; give --over-the-limit to go past that",
                    MOST_BYTES >> 30
                );
            }
            let started = Instant::now();
            let volume = PoolVolume::connect(&Config {
                target: cli.target.target()?,
                nguid: uuid(&nguid)?,
                connections,
                timeout: cli.target.timeout(),
            })?;
            eprintln!(
                "connected {connections} controllers in {:.1} ms: {} GiB in {}-byte blocks",
                started.elapsed().as_secs_f64() * 1e3,
                volume.size() >> 30,
                volume.block()
            );
            bench(
                &volume,
                &Bench {
                    op,
                    pattern: pattern.unwrap_or(match bs {
                        0..=4096 => Pattern::Random,
                        _ => Pattern::Sequential,
                    }),
                    bs,
                    depth,
                    seconds,
                    area,
                    area_len,
                    max,
                },
            )
        }
        Command::Latency {
            nguid,
            connections,
            area,
            area_len,
            small,
            large,
            depth,
            seconds,
            write,
            over_the_limit,
        } => {
            if !over_the_limit && (seconds > MOST_SECONDS || area_len > MOST_BYTES) {
                bail!(
                    "a run on the shared storage network is at most {MOST_SECONDS} seconds in an area of {} GiB; give --over-the-limit to go past that",
                    MOST_BYTES >> 30
                );
            }
            let started = Instant::now();
            let volume = PoolVolume::connect(&Config {
                target: cli.target.target()?,
                nguid: uuid(&nguid)?,
                connections,
                timeout: cli.target.timeout(),
            })?;
            eprintln!(
                "connected {connections} controllers in {:.1} ms: {} GiB in {}-byte blocks",
                started.elapsed().as_secs_f64() * 1e3,
                volume.size() >> 30,
                volume.block()
            );
            latency(
                &volume,
                &Asked {
                    area,
                    area_len,
                    small,
                    large,
                    depths: &depth,
                    seconds,
                    write,
                },
            )
        }
    }
}

fn main() -> ExitCode {
    virtax_program::logs();
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}
