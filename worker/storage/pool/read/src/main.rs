//! Saves places of the shared pool into local files, read only, and reads a
//! disk layer back out of them. Against the pool it connects one controller
//! per pool volume it reads, sends Identify to find the volume by its NGUID,
//! and Read to that volume; `identify` also reads the asymmetric namespace
//! access log (Get Log Page). It sends no Write, Flush, Write Zeroes, Dataset
//! Management or reservation command to anything.

mod controller;
mod device;
mod layer;
mod pdu;
mod queue;

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use controller::{Controller, Identity};
use device::{Device, Options};

/// The only volumes this tool reads, by the names the storage servers give
/// them, each with the variable that gives its NGUID: any other name is
/// refused, and any other namespace is identified once, to compare its NGUID,
/// and never read.
const POOLS: [(&str, &str); 2] = [
    ("storage-1", "VIRTAX_TRY_POOL_SECOND_NGUID"),
    ("storage-2", "VIRTAX_TRY_POOL_NGUID"),
];

/// The NGUID of the pool volume `pool`, from the variable [`POOLS`] names
/// for it: none is known to this tool without being told.
fn pool_nguid(pool: &str) -> Result<String> {
    let (_, name) = POOLS
        .iter()
        .find(|(known, _)| *known == pool)
        .with_context(|| format!("{pool} is not one of the pool volumes this tool reads"))?;
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .with_context(|| {
            format!("set {name} to {pool}'s NGUID: this tool knows no volume of its own")
        })
}

#[derive(Parser)]
#[command(
    about = "Save places of the pool into local files, read only, and read a disk layer out of them",
    after_help = "To see what a layer holds: list the places granted to it (from the workers' \
\"granted a segment\" lines or control's Granted changes) as POOL OFFSET lines, `dump` them on a \
worker that reaches the pool, then `segments`, `map`, `where` and `read` work on the saved files \
anywhere, without the pool."
)]
struct Cli {
    #[arg(
        long,
        help = "the pool's first address; else VIRTAX_TRY_POOL_ADDR (for dump, headers and identify)"
    )]
    addr: Option<Ipv4Addr>,
    #[arg(long, default_value_t = 4420)]
    port: u16,
    #[arg(
        long,
        help = "the pool's subsystem NQN; else VIRTAX_TRY_POOL_SUBSYSTEM"
    )]
    subnqn: Option<String>,
    #[arg(long, help = "this worker's host NQN; else VIRTAX_TRY_POOL_HOST_NQN")]
    hostnqn: Option<String>,
    #[arg(
        long,
        help = "the host id of the worker this runs on, as its storage server's configuration says"
    )]
    hostid: Option<String>,
    #[arg(long, default_value_t = 8, help = "reads in flight on the one queue")]
    depth: u16,
    #[arg(long, default_value_t = 10_000)]
    kato_ms: u32,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Lists what the controllers of `paths` paths, from `--addr` on, say of
    /// themselves, their namespaces and their asymmetric access (Identify and
    /// the asymmetric namespace access log only).
    Identify {
        #[arg(
            long,
            default_value_t = 1,
            help = "how many paths, at consecutive addresses from --addr"
        )]
        paths: u8,
    },
    /// Reads every place named in `places` ("POOL OFFSET" per line, in the
    /// order given) into `out`/POOL-OFFSET, skipping a place already saved
    /// whole, and records each in `out`/manifest.tsv.
    Dump {
        #[arg(long)]
        places: PathBuf,
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value_t = 64 << 20)]
        segment: u64,
    },
    /// Reads the first block of every segment of each pool volume this tool
    /// reads (Read only) and writes one line per segment to `out`: POOL, AT,
    /// then the header's kind, ordinal, segment size, own place, layer and
    /// node, or `none` and why the block is no segment header.
    Headers {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value_t = 64 << 20)]
        segment: u64,
    },
    /// Lists the saved files with their segment headers: kind, ordinal,
    /// layer and the node that wrote it.
    Segments {
        #[arg(long)]
        dir: PathBuf,
    },
    /// Says what a layer's map holds and which segments of its log are saved.
    Map {
        #[command(flatten)]
        layer: LayerArgs,
    },
    /// Replays the layer's log from where its map was taken, over the saved
    /// segments: every batch by the layer's tag, the next sequence and each
    /// data entry's checksum, as its storage server replays it. Says where it
    /// ended and why; from a checkpoint slot, also whether it reached the
    /// other slot's next batch.
    Replay {
        #[command(flatten)]
        layer: LayerArgs,
    },
    /// Says where each range of `len` bytes from `offset` of the layer's disk is:
    /// its log position and segment, zeros, or below the layer.
    Where {
        #[command(flatten)]
        layer: LayerArgs,
        #[arg(long)]
        offset: u64,
        #[arg(long, default_value_t = 4096)]
        len: u64,
    },
    /// Writes `len` bytes from `offset` of the layer's disk to `out`; what the
    /// layer does not have is written as zeros and counted.
    Read {
        #[command(flatten)]
        layer: LayerArgs,
        #[arg(long)]
        offset: u64,
        #[arg(long)]
        len: u64,
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(clap::Args)]
struct LayerArgs {
    #[arg(long, help = "the directory `dump` saved into")]
    dir: PathBuf,
    #[arg(long, help = "the layer's name, as segment headers carry it")]
    layer: String,
    #[arg(
        long,
        help = "read through checkpoint slot 0 or 1 instead of the map the layer was made whole with"
    )]
    checkpoint: Option<u32>,
}

impl LayerArgs {
    fn open(&self) -> Result<layer::Layer> {
        let from = match self.checkpoint {
            None => layer::MapFrom::Whole,
            Some(slot @ (0 | 1)) => layer::MapFrom::Checkpoint(slot),
            Some(other) => bail!("a layer has checkpoint slots 0 and 1, not {other}"),
        };
        layer::Layer::open(&self.dir, &self.layer, from)
    }
}

fn uuid(s: &str) -> Result<[u8; 16]> {
    let hex: String = s.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 {
        bail!("{s}: not a UUID");
    }
    let mut out = [0u8; 16];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).with_context(|| s.to_string())?;
    }
    Ok(out)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// `given`, else the variable `name`, else a failure that says how to give
/// it: nothing of a pool is known to this tool without being told.
fn given_or(given: Option<&str>, flag: &str, name: &str) -> Result<String> {
    match given {
        Some(given) => Ok(given.to_owned()),
        None => std::env::var(name)
            .ok()
            .filter(|value| !value.is_empty())
            .with_context(|| {
                format!("give {flag} or set {name}: this tool knows no pool of its own")
            }),
    }
}

impl Cli {
    fn addr(&self) -> Result<Ipv4Addr> {
        let addr = self.addr.map(|addr| addr.to_string());
        let addr = given_or(addr.as_deref(), "--addr", "VIRTAX_TRY_POOL_ADDR")?;
        addr.parse()
            .with_context(|| format!("{addr} is no IPv4 address for --addr"))
    }

    fn subnqn(&self) -> Result<String> {
        given_or(
            self.subnqn.as_deref(),
            "--subnqn",
            "VIRTAX_TRY_POOL_SUBSYSTEM",
        )
    }

    fn target(&self) -> Result<SocketAddr> {
        Ok(SocketAddr::V4(SocketAddrV4::new(self.addr()?, self.port)))
    }

    fn identity(&self) -> Result<Identity> {
        let hostid = self
            .hostid
            .as_deref()
            .context("--hostid is needed to reach the pool")?;
        Ok(Identity {
            hostnqn: given_or(
                self.hostnqn.as_deref(),
                "--hostnqn",
                "VIRTAX_TRY_POOL_HOST_NQN",
            )?,
            hostid: uuid(hostid)?,
        })
    }
}

fn pool_name(nguid: &[u8; 16]) -> &'static str {
    POOLS
        .iter()
        .find(|(name, _)| {
            pool_nguid(name)
                .ok()
                .and_then(|n| uuid(&n).ok())
                .is_some_and(|n| n == *nguid)
        })
        .map_or("-", |(name, _)| *name)
}

fn ana_state(code: u8) -> &'static str {
    match code & 0xf {
        0x1 => "optimized",
        0x2 => "non-optimized",
        0x3 => "inaccessible",
        0x4 => "persistent-loss",
        0xf => "change",
        _ => "reserved",
    }
}

fn identify(cli: &Cli, paths: u8) -> Result<()> {
    let identity = cli.identity()?;
    let (first, subnqn) = (cli.addr()?, cli.subnqn()?);
    for i in 0..paths {
        let addr = Ipv4Addr::from(u32::from(first) + u32::from(i));
        let target = SocketAddr::V4(SocketAddrV4::new(addr, cli.port));
        let mut c = match Controller::connect(target, &subnqn, &identity, cli.kato_ms) {
            Ok(c) => c,
            Err(e) => {
                println!("path {target}: no controller: {e}");
                continue;
            }
        };
        let shown = identify_path(&mut c, target);
        let _ = c.shutdown();
        if let Err(e) = shown {
            println!("path {target}: {e:#}");
        }
    }
    Ok(())
}

fn identify_path(c: &mut Controller, target: SocketAddr) -> Result<()> {
    let id = c.identify(0, 1, 0)?;
    let text = |r: std::ops::Range<usize>| String::from_utf8_lossy(&id[r]).trim().to_owned();
    let ana = id[76] & (1 << 3) != 0;
    println!(
        "path {target}: cntlid {} model {:?} firmware {:?} cmic {:#04x} ana {} anatt {} s anacap {:#04x} anagrpmax {} nanagrpid {}",
        c.cntlid,
        text(24..64),
        text(64..72),
        id[76],
        if ana { "reported" } else { "not reported" },
        id[342],
        id[343],
        pdu::le32(&id, 344),
        pdu::le32(&id, 348),
    );
    let namespaces = c.namespaces()?;
    for ns in &namespaces {
        println!(
            "path {target}: nsid {} nguid {} {} GiB {}-byte blocks group {} {}",
            ns.nsid,
            hex(&ns.nguid),
            (ns.blocks << ns.lba_shift) >> 30,
            1u64 << ns.lba_shift,
            ns.ana_group,
            pool_name(&ns.nguid),
        );
    }
    if !ana {
        return Ok(());
    }
    let log = c.ana_log()?;
    let groups = usize::from(pdu::le16(&log, 8));
    println!(
        "path {target}: ana log change {} groups {groups}",
        pdu::le64(&log, 0)
    );
    let mut at = 16;
    for _ in 0..groups {
        if at + 32 > log.len() {
            break;
        }
        let group = pdu::le32(&log, at);
        let count = pdu::le32(&log, at + 4) as usize;
        let state = ana_state(log[at + 16]);
        let nsids: Vec<u32> = (0..count)
            .map(|k| at + 32 + k * 4)
            .take_while(|&o| o + 4 <= log.len())
            .map(|o| pdu::le32(&log, o))
            .collect();
        let named: Vec<String> = nsids
            .iter()
            .map(|n| {
                let name = namespaces
                    .iter()
                    .find(|ns| ns.nsid == *n)
                    .map_or("-", |ns| pool_name(&ns.nguid));
                format!("{n}({name})")
            })
            .collect();
        println!(
            "path {target}: group {group} {state} nsids {}",
            named.join(" ")
        );
        at += 32 + count * 4;
    }
    Ok(())
}

fn saved_whole(path: &Path, segment: u64) -> bool {
    fs::metadata(path).is_ok_and(|m| m.len() == segment)
}

fn dump(cli: &Cli, places: &Path, out: &Path, segment: u64) -> Result<()> {
    let list = fs::read_to_string(places).with_context(|| places.display().to_string())?;
    let mut wanted: Vec<(String, u64)> = Vec::new();
    for (n, line) in list.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut it = line.split_whitespace();
        let (Some(pool), Some(at), None) = (it.next(), it.next(), it.next()) else {
            bail!("line {}: expected POOL OFFSET: {line}", n + 1);
        };
        if !POOLS.iter().any(|(name, _)| *name == pool) {
            bail!(
                "line {}: {pool} is not one of the pool volumes this tool reads",
                n + 1
            );
        }
        let at: u64 = at.parse().with_context(|| format!("line {}", n + 1))?;
        if !at.is_multiple_of(segment) {
            bail!("line {}: {at} is not a segment's start", n + 1);
        }
        wanted.push((pool.to_owned(), at));
    }
    fs::create_dir_all(out)?;
    let mut manifest = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out.join("manifest.tsv"))?;
    let mut devices: BTreeMap<String, Device> = BTreeMap::new();
    let started = Instant::now();
    let (mut read, mut skipped, mut bytes) = (0usize, 0usize, 0u64);
    for (index, (pool, at)) in wanted.iter().enumerate() {
        let path = out.join(format!("{pool}-{at}"));
        if saved_whole(&path, segment) {
            skipped += 1;
            continue;
        }
        if !devices.contains_key(pool) {
            let nguid = pool_nguid(pool)?;
            let d = Device::open(&Options {
                addr: cli.target()?,
                subnqn: cli.subnqn()?,
                identity: cli.identity()?,
                nguid: uuid(&nguid)?,
                depth: cli.depth,
                kato_ms: cli.kato_ms,
            })?;
            eprintln!(
                "open {pool}: nsid {} nguid {} {} GiB, reads of {} KiB",
                d.ns.nsid,
                hex(&d.ns.nguid),
                d.bytes() >> 30,
                d.max_bytes >> 10
            );
            devices.insert(pool.clone(), d);
        }
        let d = devices.get_mut(pool).context("opened")?;
        let took = Instant::now();
        let data = d
            .read_at(*at, segment as usize)
            .with_context(|| format!("reading {pool} at {at}"))?;
        let temporary = out.join(format!(".{pool}-{at}.part"));
        let mut file = fs::File::create(&temporary)?;
        file.write_all(&data)?;
        file.sync_all()?;
        fs::rename(&temporary, &path)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
        writeln!(
            manifest,
            "{pool}\t{at}\t{}\t{now}\t{}\t{:016x}",
            data.len(),
            took.elapsed().as_millis(),
            fnv(&data)
        )?;
        manifest.sync_data()?;
        read += 1;
        bytes += data.len() as u64;
        if read % 16 == 0 || index + 1 == wanted.len() {
            let secs = started.elapsed().as_secs_f64();
            eprintln!(
                "{}/{} places ({read} read, {skipped} already saved), {:.1} GB in {secs:.0} s, {:.0} MB/s",
                index + 1,
                wanted.len(),
                bytes as f64 / 1e9,
                bytes as f64 / 1e6 / secs.max(0.001)
            );
        }
    }
    for (_, d) in devices {
        d.close();
    }
    eprintln!("done: {read} read, {skipped} already saved");
    Ok(())
}

fn headers(cli: &Cli, out: &Path, segment: u64) -> Result<()> {
    let mut file = fs::File::create(out).with_context(|| out.display().to_string())?;
    writeln!(
        file,
        "pool\tat\theader\tkind\tordinal\tsize\tplace\tlayer\tnode"
    )?;
    for (pool, _) in POOLS {
        let nguid = pool_nguid(pool)?;
        let mut d = Device::open(&Options {
            addr: cli.target()?,
            subnqn: cli.subnqn()?,
            identity: cli.identity()?,
            nguid: uuid(&nguid)?,
            depth: cli.depth,
            kato_ms: cli.kato_ms,
        })?;
        let bytes = d.bytes();
        eprintln!(
            "open {pool}: nsid {} nguid {} {} GiB, {} segments of {} MiB",
            d.ns.nsid,
            hex(&d.ns.nguid),
            bytes >> 30,
            bytes / segment,
            segment >> 20
        );
        let started = Instant::now();
        let block = 4096usize.max(1usize << d.ns.lba_shift);
        let mut at = 0u64;
        let mut count = 0u64;
        while at + block as u64 <= bytes {
            let data = d
                .read_at(at, block)
                .with_context(|| format!("reading {pool} at {at}"))?;
            match layer::header(Path::new(""), &data) {
                Ok(found) => {
                    let place =
                        u64::from_le_bytes(data[24..32].try_into().context("a header's place")?);
                    writeln!(
                        file,
                        "{pool}\t{at}\tsegment\t{}\t{}\t{}\t{place}\t{}\t{}",
                        found.kind.name(),
                        found.ordinal,
                        found.size,
                        found.layer,
                        found.node
                    )?;
                }
                Err(why) => writeln!(file, "{pool}\t{at}\tnone\t{why:?}\t\t\t\t\t")?,
            }
            count += 1;
            if count.is_multiple_of(4096) {
                eprintln!(
                    "{pool}: {count} segments read in {:.0} s",
                    started.elapsed().as_secs_f64()
                );
            }
            at += segment;
        }
        eprintln!(
            "{pool}: {count} segments read in {:.0} s",
            started.elapsed().as_secs_f64()
        );
        d.close();
    }
    file.sync_all()?;
    Ok(())
}

fn list_segments(dir: &Path) -> Result<()> {
    for (path, segment) in layer::segments(dir)? {
        let file = path
            .file_name()
            .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
        match segment {
            Ok(segment) => println!(
                "{file} {} {} {} {}",
                segment.kind.name(),
                segment.ordinal,
                segment.layer,
                segment.node
            ),
            Err(why) => println!("{file} not a segment: {why:?}"),
        }
    }
    Ok(())
}

fn replay(args: &LayerArgs) -> Result<()> {
    let read = args.open()?;
    let replayed = read.replay()?;
    println!(
        "layer {}: replayed from log {} (batch {}): {} batches, to log {} (next batch {})",
        read.name, replayed.from, replayed.from_seq, replayed.batches, replayed.at, replayed.seq,
    );
    for (at, why) in &replayed.stopped {
        println!(
            "  no batch {} of the layer at log {at} (segment {}, {} into it): {why:?}",
            replayed.seq,
            at / read.segment,
            at % read.segment
        );
    }
    let Some(slot) = args.checkpoint else {
        return Ok(());
    };
    let other = 1 - slot;
    match layer::Layer::open(&args.dir, &args.layer, layer::MapFrom::Checkpoint(other)) {
        Ok(other_read) => {
            let wanted = other_read.map.next_seq;
            println!(
                "  checkpoint slot {other} names log {} (next batch {wanted}): {}",
                other_read.map.log_end,
                match replayed.seq >= wanted {
                    true => "reached",
                    false => "NOT reached",
                }
            );
        }
        Err(error) => println!("  checkpoint slot {other} is not read: {error:#}"),
    }
    Ok(())
}

fn show_map(args: &LayerArgs) -> Result<()> {
    let read = args.open()?;
    let map = &read.map;
    let data: u64 = map
        .extents
        .iter()
        .filter(|extent| extent.place.is_some())
        .map(|extent| extent.sectors * layer::SECTOR)
        .sum();
    let needed: std::collections::BTreeSet<u32> = map
        .extents
        .iter()
        .filter_map(|extent| {
            extent
                .place
                .map(|place| (place, extent.sectors * layer::SECTOR))
        })
        .flat_map(|(place, len)| {
            let first = place / read.segment;
            let last = (place + len - 1) / read.segment;
            (first..=last).filter_map(|ordinal| u32::try_from(ordinal).ok())
        })
        .collect();
    let missing: Vec<&u32> = needed
        .iter()
        .filter(|ordinal| !read.logs().contains_key(ordinal))
        .collect();
    println!(
        "layer {}: log end {}, next batch {}, {} extents ({:.1} GB of data); log segments saved {}, the map reads {}, missing {}{}",
        read.name,
        map.log_end,
        map.next_seq,
        map.extents.len(),
        data as f64 / 1e9,
        read.logs().len(),
        needed.len(),
        missing.len(),
        if missing.is_empty() {
            String::new()
        } else {
            format!(": {missing:?}")
        }
    );
    Ok(())
}

fn show_where(args: &LayerArgs, offset: u64, len: u64) -> Result<()> {
    let read = args.open()?;
    if !offset.is_multiple_of(layer::SECTOR) || !len.is_multiple_of(layer::SECTOR) {
        bail!("{offset}+{len} is not in whole sectors");
    }
    for piece in read.pieces(offset / layer::SECTOR, len / layer::SECTOR) {
        match piece {
            layer::Piece::Log {
                sector,
                sectors,
                at,
            } => {
                let ordinal = at / read.segment;
                let file = u32::try_from(ordinal)
                    .ok()
                    .and_then(|ordinal| read.logs().get(&ordinal))
                    .map_or_else(|| "not saved".to_owned(), |path| path.display().to_string());
                println!(
                    "bytes {}..{}: log position {at} (segment {ordinal}, {file})",
                    sector * layer::SECTOR,
                    (sector + sectors) * layer::SECTOR
                );
            }
            layer::Piece::Zeros { sector, sectors } => {
                println!(
                    "bytes {}..{}: zeros",
                    sector * layer::SECTOR,
                    (sector + sectors) * layer::SECTOR
                );
            }
            layer::Piece::Below { sector, sectors } => println!(
                "bytes {}..{}: below this layer",
                sector * layer::SECTOR,
                (sector + sectors) * layer::SECTOR
            ),
        }
    }
    Ok(())
}

fn read_out(args: &LayerArgs, offset: u64, len: u64, out: &Path) -> Result<()> {
    let read = args.open()?;
    let (bytes, below) = read.read(offset, len)?;
    fs::write(out, &bytes).with_context(|| out.display().to_string())?;
    eprintln!(
        "{} bytes written to {}{}",
        bytes.len(),
        out.display(),
        if below > 0 {
            format!(
                "; {} bytes are below this layer and written as zeros",
                below * layer::SECTOR
            )
        } else {
            String::new()
        }
    );
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match &cli.command {
        Command::Identify { paths } => identify(&cli, *paths),
        Command::Dump {
            places,
            out,
            segment,
        } => dump(&cli, places, out, *segment),
        Command::Headers { out, segment } => headers(&cli, out, *segment),
        Command::Segments { dir } => list_segments(dir),
        Command::Map { layer } => show_map(layer),
        Command::Replay { layer } => replay(layer),
        Command::Where { layer, offset, len } => show_where(layer, *offset, *len),
        Command::Read {
            layer,
            offset,
            len,
            out,
        } => read_out(layer, *offset, *len, out),
    }
}
