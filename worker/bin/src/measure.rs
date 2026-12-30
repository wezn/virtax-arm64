use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use virtax_cluster::Usage;

use crate::cluster::Cluster;
use crate::metered::HostPressure;

pub const EVERY: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Ticks {
    busy: u64,
    all: u64,
}

fn ticks(stat: &str) -> Option<Ticks> {
    let counts: Vec<u64> = stat
        .lines()
        .find_map(|line| line.strip_prefix("cpu "))?
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    // user, nice, system, idle, iowait, irq, softirq and steal: what follows
    // (guest, guest_nice) is counted in user and nice already.
    let all: u64 = counts.iter().take(8).sum();
    let idle = counts.get(3).copied().unwrap_or(0) + counts.get(4).copied().unwrap_or(0);
    Some(Ticks {
        busy: all - idle,
        all,
    })
}

fn load(loadavg: &str, cpus: usize) -> Option<f64> {
    let one: f64 = loadavg.split_whitespace().next()?.parse().ok()?;
    Some(one / cpus.max(1) as f64)
}

fn memory(meminfo: &str) -> Option<f64> {
    let field = |name: &str| -> Option<f64> {
        meminfo
            .lines()
            .find_map(|line| line.strip_prefix(name))?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    };
    let total = field("MemTotal:")?;
    let available = field("MemAvailable:")?;
    Some(1.0 - available / total)
}

/// The kibibytes /proc/meminfo gives for `name`, in bytes.
fn bytes(meminfo: &str, name: &str) -> Option<u64> {
    let kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix(name))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    kib.checked_mul(1024)
}

/// How much of the host's memory is in use now: all of it but what the kernel
/// could hand out without swapping. The host module's pages for machines count
/// in it; the page cache does not.
fn memory_in_use(meminfo: &str) -> Option<u64> {
    let total = bytes(meminfo, "MemTotal:")?;
    let available = bytes(meminfo, "MemAvailable:")?;
    Some(total.saturating_sub(available))
}

/// How much of the memory not in use the kernel would first have to reclaim,
/// the page cache above all: what it could hand out but has not free now. In
/// use, reclaimable and free together are all of the host's memory.
fn memory_reclaimable(meminfo: &str) -> Option<u64> {
    let available = bytes(meminfo, "MemAvailable:")?;
    let free = bytes(meminfo, "MemFree:")?;
    Some(available.saturating_sub(free))
}

fn memory_total(meminfo: &str) -> Option<u64> {
    let kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    Some(kib * 1024)
}

/// Cumulative stall microseconds from a `/proc/pressure/*` line (`some` or `full`).
fn pressure_total(psi: &str, kind: &str) -> Option<u64> {
    let line = psi.lines().find(|line| line.starts_with(kind))?;
    line.split_whitespace()
        .find_map(|field| field.strip_prefix("total="))?
        .parse()
        .ok()
}

fn stall_ratio(before: Option<u64>, after: Option<u64>, elapsed: Duration) -> Option<f64> {
    let dt_us = elapsed.as_micros() as f64;
    if dt_us <= 0.0 {
        return None;
    }
    let delta = after?.saturating_sub(before?) as f64;
    Some((delta / dt_us).clamp(0.0, 1.0))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SwapPages {
    in_pages: u64,
    out_pages: u64,
}

fn swap_pages(vmstat: &str) -> Option<SwapPages> {
    let mut in_pages = None;
    let mut out_pages = None;
    for line in vmstat.lines() {
        if let Some(rest) = line.strip_prefix("pswpin ") {
            in_pages = rest.trim().parse().ok();
        } else if let Some(rest) = line.strip_prefix("pswpout ") {
            out_pages = rest.trim().parse().ok();
        }
    }
    Some(SwapPages {
        in_pages: in_pages?,
        out_pages: out_pages?,
    })
}

/// What the worker reports of what is pinned to it: each layer's word, as the
/// storage server last told it: whole, or the room its own disk lacks for it
/// (none while it is being fetched).
fn told_pinned(
    pinned: &std::collections::BTreeMap<crate::state::AnyLayer, crate::link::PinnedHere>,
) -> Vec<virtax_cluster::proto::PinnedHere> {
    use virtax_cluster::proto::stored_layer_name::Name;
    pinned
        .iter()
        .map(|(of, here)| {
            let name = match of {
                crate::state::AnyLayer::Disk(layer) => Name::Disk(layer.0.clone()),
                crate::state::AnyLayer::Memory(layer) => Name::Memory(layer.0.clone()),
                crate::state::AnyLayer::State(point) => Name::State(point.0.clone()),
            };
            let (whole, lacks) = match here {
                crate::link::PinnedHere::Whole => (true, None),
                crate::link::PinnedHere::Lacking { room } => {
                    (false, Some(*room).filter(|room| *room > 0))
                }
            };
            virtax_cluster::proto::PinnedHere {
                of: Some(virtax_cluster::proto::StoredLayerName { name: Some(name) }),
                whole,
                lacks,
            }
        })
        .collect()
}

fn page_size() -> u64 {
    // SAFETY: sysconf(_SC_PAGESIZE) is a standard POSIX query with no pointers.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(size).ok().filter(|&s| s > 0).unwrap_or(4096)
}

#[allow(clippy::useless_conversion)]
fn root_disk() -> Option<(u64, u64)> {
    // SAFETY: an all-zero statvfs is a valid value for the kernel to fill in.
    let mut seen: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: "/" is a valid NUL-terminated static string and seen outlives the call.
    if unsafe { libc::statvfs(c"/".as_ptr(), &raw mut seen) } != 0 {
        return None;
    }
    let unit = u64::from(seen.f_frsize);
    Some((
        u64::from(seen.f_blocks).saturating_mul(unit),
        u64::from(seen.f_bavail).saturating_mul(unit),
    ))
}

fn busy(before: Ticks, after: Ticks) -> f64 {
    let all = after.all.saturating_sub(before.all);
    match all {
        0 => 0.0,
        all => after.busy.saturating_sub(before.busy) as f64 / all as f64,
    }
}

fn read(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// The bytes the kernel could hand out now without swapping.
pub fn memory_available() -> Option<u64> {
    bytes(&read("/proc/meminfo"), "MemAvailable:")
}

pub fn host_memory() -> u64 {
    memory_total(&read("/proc/meminfo")).unwrap_or(0)
}

/// How long one usage report may take before the next one is due anyway.
pub const DEADLINE: Duration = Duration::from_secs(5);

/// Measures and reports on a thread and runtime of its own, so that a worker
/// whose other work keeps its runtime busy still says it is there.
pub async fn on_own_thread<C: Cluster>(
    cluster: Arc<C>,
    stop: CancellationToken,
    putting_away: bool,
    heard: Arc<crate::link::Hearing>,
) -> anyhow::Result<()> {
    on_own_thread_every(cluster, stop, putting_away, heard, EVERY).await
}

async fn on_own_thread_every<C: Cluster>(
    cluster: Arc<C>,
    stop: CancellationToken,
    putting_away: bool,
    heard: Arc<crate::link::Hearing>,
    every: Duration,
) -> anyhow::Result<()> {
    let (ended, done) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name(String::from("virtax-usage"))
        .spawn(move || {
            let ran = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map(|runtime| {
                    runtime.block_on(measure(cluster, stop, putting_away, heard, every));
                });
            let _ = ended.send(ran);
        })?;
    done.await
        .map_err(|_| anyhow::anyhow!("the usage thread ended without saying why"))?
        .map_err(anyhow::Error::from)
}

/// What a worker says of the memory it puts away: nothing when its
/// configuration puts none away; else what its host module holds, or, when
/// the module cannot be read this time, what it last said (none read yet:
/// nothing put away and no room), so that the cluster, which counts a worker
/// that puts memory away apart from one that does not, never sees it flip
/// between the two while its configuration stays as it is.
fn put_away_said(
    putting_away: bool,
    held: impl FnOnce() -> Option<(u64, u64)>,
    last: &mut Option<(u64, u64)>,
) -> Option<(u64, u64)> {
    if !putting_away {
        return None;
    }
    let held = held();
    if held.is_some() {
        *last = held;
    }
    Some(last.unwrap_or((0, 0)))
}

async fn measure<C: Cluster>(
    cluster: Arc<C>,
    stop: CancellationToken,
    putting_away: bool,
    heard: Arc<crate::link::Hearing>,
    every: Duration,
) {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    let page = page_size();
    // The first report goes at once, for it says what this build applies,
    // which a join waits for; it has measured over no time, so it says
    // nothing of the time between two readings.
    let mut before: Option<Ticks> = None;
    let mut before_psi_cpu = None;
    let mut before_psi_mem = None;
    let mut before_psi_io = None;
    let mut before_swap: Option<SwapPages> = None;
    let mut last_at = Instant::now();
    let mut last_away = None;
    let mut every = tokio::time::interval(every);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = every.tick() => {}
            () = stop.cancelled() => return,
        }
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(last_at);
        last_at = now;

        let after = ticks(&read("/proc/stat"));
        let meminfo = read("/proc/meminfo");
        let away = put_away_said(putting_away, crate::away::held, &mut last_away);
        let disk = heard.disk();
        let usage = Usage {
            load: load(&read("/proc/loadavg"), cpus).unwrap_or(0.0),
            cpu: match (before, after) {
                (Some(before), Some(after)) => busy(before, after),
                _ => 0.0,
            },
            memory: memory(&meminfo).unwrap_or(0.0),
            cpus: u32::try_from(cpus).unwrap_or(u32::MAX),
            memory_total: memory_total(&meminfo).unwrap_or(0),
            memory_in_use: memory_in_use(&meminfo),
            memory_reclaimable: memory_reclaimable(&meminfo),
            memory_put_away: away.map(|(put_away, _)| put_away),
            put_away_room: away.map(|(_, room)| room),
            disk: disk.map(|disk| disk.size),
            disk_used: disk.map(|disk| disk.used),
            disk_unpushed: disk.map(|disk| disk.unpushed),
            disk_cached: disk.map(|disk| disk.cached),
            pinned: heard.read(|heard| told_pinned(&heard.pinned)),
        };
        before = after;

        let after_psi_cpu = pressure_total(&read("/proc/pressure/cpu"), "some ");
        let after_psi_mem = pressure_total(&read("/proc/pressure/memory"), "full ");
        let after_psi_io = pressure_total(&read("/proc/pressure/io"), "full ");
        let after_swap = swap_pages(&read("/proc/vmstat"));
        let (swap_in_bytes, swap_out_bytes) = match (before_swap, after_swap) {
            (Some(b), Some(a)) => (
                a.in_pages.saturating_sub(b.in_pages).saturating_mul(page),
                a.out_pages.saturating_sub(b.out_pages).saturating_mul(page),
            ),
            _ => (0, 0),
        };
        let disk = root_disk();
        let pressure = HostPressure {
            cpu: stall_ratio(before_psi_cpu, after_psi_cpu, elapsed),
            memory: stall_ratio(before_psi_mem, after_psi_mem, elapsed),
            io: stall_ratio(before_psi_io, after_psi_io, elapsed),
            swap_in_bytes,
            swap_out_bytes,
            root_disk_total: disk.map(|(total, _)| total),
            root_disk_available: disk.map(|(_, avail)| avail),
        };
        before_psi_cpu = after_psi_cpu;
        before_psi_mem = after_psi_mem;
        before_psi_io = after_psi_io;
        before_swap = after_swap;

        crate::metered::usage(&usage);
        crate::metered::host(&pressure);
        if tokio::time::timeout(DEADLINE, cluster.usage(usage))
            .await
            .is_err()
        {
            tracing::warn!(
                seconds = DEADLINE.as_secs(),
                "a usage report was not taken in time; the next one goes when it is due"
            );
        }
    }
}

#[cfg(test)]
mod own_thread_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A worker that puts memory away says so at every report, a reading of
    /// its host module that fails included: what it last read, or none put
    /// away and no room before it has read once. One that puts none away
    /// says nothing of it.
    #[test]
    fn a_worker_that_puts_memory_away_says_so_at_every_report() {
        let mut last = None;
        assert_eq!(put_away_said(true, || None, &mut last), Some((0, 0)));
        assert_eq!(
            put_away_said(true, || Some((5, 9)), &mut last),
            Some((5, 9))
        );
        assert_eq!(put_away_said(true, || None, &mut last), Some((5, 9)));
        assert_eq!(
            put_away_said(true, || Some((6, 8)), &mut last),
            Some((6, 8))
        );
        let mut none = None;
        assert_eq!(put_away_said(false, || Some((5, 9)), &mut none), None);
        assert_eq!(put_away_said(false, || None, &mut none), None);
    }

    /// The report says of each pinned layer what the storage server last
    /// told: whole; not yet, with no room named while it is being fetched;
    /// or not, with the room the worker's own disk lacks for it.
    #[test]
    fn the_report_says_how_far_each_pinned_layer_is_here() {
        use crate::link::PinnedHere;
        use crate::state::AnyLayer;
        use virtax_cluster::proto::stored_layer_name::Name;
        let told = told_pinned(&std::collections::BTreeMap::from([
            (AnyLayer::Disk("image".into()), PinnedHere::Whole),
            (
                AnyLayer::Memory("mch_a.1".into()),
                PinnedHere::Lacking { room: 0 },
            ),
            (
                AnyLayer::State("p".into()),
                PinnedHere::Lacking { room: 4096 },
            ),
        ]));
        let said: Vec<(Option<Name>, bool, Option<u64>)> = told
            .into_iter()
            .map(|here| (here.of.and_then(|of| of.name), here.whole, here.lacks))
            .collect();
        assert_eq!(
            said,
            vec![
                (Some(Name::Disk("image".into())), true, None),
                (Some(Name::Memory("mch_a.1".into())), false, None),
                (Some(Name::State("p".into())), false, Some(4096)),
            ]
        );
    }

    #[test]
    fn memory_in_use_is_all_but_what_the_kernel_could_hand_out() {
        let meminfo = "MemTotal:       1000 kB\nMemFree:          10 kB\nMemAvailable:    250 kB\nCached:         600 kB\n";
        assert_eq!(memory_in_use(meminfo), Some(750 * 1024));
        assert_eq!(memory_in_use("MemTotal: 1000 kB\n"), None);
    }

    #[test]
    fn reclaimable_memory_is_what_could_be_handed_out_but_is_not_free_and_the_three_make_the_whole()
    {
        let meminfo = "MemTotal:       1000 kB\nMemFree:          40 kB\nMemAvailable:    250 kB\nCached:         600 kB\n";
        assert_eq!(memory_reclaimable(meminfo), Some(210 * 1024));
        assert_eq!(
            memory_in_use(meminfo).unwrap() + memory_reclaimable(meminfo).unwrap() + 40 * 1024,
            memory_total(meminfo).unwrap()
        );
        assert_eq!(memory_reclaimable("MemAvailable: 250 kB\n"), None);
    }

    #[test]
    fn usage_is_read_from_what_the_kernel_counts() {
        let before = ticks("cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 1 2 3\n").unwrap();
        let after = ticks("cpu  200 0 200 1300 100 0 0 0 0 0\n").unwrap();
        assert_eq!(
            before,
            Ticks {
                busy: 200,
                all: 1000
            }
        );
        assert!((busy(before, after) - 0.25).abs() < 1e-9);
        assert!((load("3.00 2.00 1.00 1/100 42", 4).unwrap() - 0.75).abs() < 1e-9);
        let used = memory("MemTotal: 1000 kB\nMemFree: 10 kB\nMemAvailable: 250 kB\n").unwrap();
        assert!((used - 0.75).abs() < 1e-9);
    }

    /// The time the processors run machines is counted once: Linux counts a
    /// guest's time in user and again in guest, and a niced guest's in nice
    /// and again in guest_nice. A host whose processors run machines half
    /// the time and are idle the rest is half busy. A line of a kernel that
    /// gives fewer columns reads as well.
    #[test]
    fn a_host_s_time_running_machines_is_counted_busy_once() {
        let before = ticks(
            "cpu  0 0 0 0 0 0 0 0 0 0
",
        )
        .unwrap();
        let after = ticks(
            "cpu  400 100 0 500 0 0 0 0 400 100
",
        )
        .unwrap();
        assert!(
            (busy(before, after) - 0.5).abs() < 1e-9,
            "{}",
            busy(before, after)
        );
        let short = ticks(
            "cpu  100 0 100 800
",
        )
        .unwrap();
        assert_eq!(
            short,
            Ticks {
                busy: 200,
                all: 1000
            }
        );
    }

    #[test]
    fn pressure_and_swap_are_read_from_proc() {
        let psi = "some avg10=1.25 avg60=0.50 avg300=0.10 total=1500000\nfull avg10=0.40 avg60=0.20 avg300=0.05 total=500000\n";
        assert_eq!(pressure_total(psi, "some "), Some(1_500_000));
        assert_eq!(pressure_total(psi, "full "), Some(500_000));
        let ratio = stall_ratio(Some(1_000_000), Some(1_500_000), Duration::from_secs(10)).unwrap();
        assert!((ratio - 0.05).abs() < 1e-9);

        let vmstat = "nr_free_pages 12345\npswpin 42\npswpout 99\n";
        assert_eq!(
            swap_pages(vmstat),
            Some(SwapPages {
                in_pages: 42,
                out_pages: 99,
            })
        );
    }
}
