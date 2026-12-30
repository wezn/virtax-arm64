//! Whether a worker's host has the room its machines write in
//! (installer:enoughDisk): what is free of the file system the worker keeps
//! its layers on, against what a worker keeps free of it
//! ([`virtax_program::kept_free`], the storage server's own figure), and what a
//! file pool on the same file system may still take of it.

use crate::ssh::shell_quote;
use crate::up::shown;

/// What a worker's host said of the file system its layers are on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiskLook {
    free: u64,
    total: u64,
    pools: Vec<PoolLook>,
    /// The worker's put_away file, as the same look says it.
    away: Option<PoolLook>,
}

/// A file pool of the worker's, as its host said it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PoolLook {
    file: String,
    /// Whether the pool file is on the file system the layers are on.
    same: bool,
    /// What the pool file may still take of it: its size less what it holds.
    grows: u64,
}

/// The host's look, a part of the worker's preflight: the nearest directory of
/// `layers` that is there (a first install makes it), its file system's free
/// room and size as statvfs says them (what a user may take, in fundamental
/// blocks, as the storage server reads them), and for each file pool of
/// `pools` (its file and its size) whether it is on that file system and how
/// much more it may take of it. A look that cannot be made says nothing.
pub(crate) fn disk_check(layers: &str, pools: &[(&str, u64)], away: Option<(&str, u64)>) -> String {
    let mut script = format!(
        r#"layers={layers}
nearest() {{ sudo -n sh -c 'dir=$1; while [ ! -d "$dir" ]; do dir=$(dirname "$dir"); done; printf "%s\n" "$dir"' sh "$1"; }}
pool_look() {{
    kind=$1
    shift
    dir=$(nearest "$(dirname "$1")") || return 0
    same=0
    [ "$(sudo -n stat -c %d "$dir" 2>/dev/null)" != "$device" ] || same=1
    held=0
    if sudo -n test -e "$1"; then
        held=$(sudo -n stat -c '%b %B' "$1" 2>/dev/null | awk '{{ print $1 * $2 }}') || held=0
    fi
    grows=0
    [ "$2" -le "${{held:-0}}" ] || grows=$(( $2 - ${{held:-0}} ))
    echo "$kind $same $grows $1"
}}
if dir=$(nearest "$layers") && seen=$(sudo -n stat -f -c '%a %S %b' "$dir" 2>/dev/null) && device=$(sudo -n stat -c %d "$dir" 2>/dev/null); then
    set -- $seen
    echo "disk $(( $1 * $2 )) $(( $3 * $2 ))"
"#,
        layers = shell_quote(layers)
    );
    for (file, size) in pools {
        script.push_str(&format!(
            "    pool_look pool {} {size}\n",
            shell_quote(file)
        ));
    }
    if let Some((file, size)) = away {
        script.push_str(&format!(
            "    pool_look away {} {size}\n",
            shell_quote(file)
        ));
    }
    script.push_str("fi\n");
    script
}

/// A size under `kept`, shown so that it never reads as `kept` itself:
/// rounded down, to the MiB when it is within a GiB of it, else to the tenth
/// of a GiB.
fn shown_under(bytes: u64, kept: u64) -> String {
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    if bytes >= kept || bytes < GIB {
        return shown(bytes);
    }
    if kept - bytes < GIB {
        return format!("{} MiB", bytes / MIB);
    }
    let tenths = bytes * 10 / GIB;
    match tenths % 10 {
        0 => format!("{} GiB", tenths / 10),
        tenth => format!("{}.{tenth} GiB", tenths / 10),
    }
}

/// What the host's look said, from the preflight's output; none when it said
/// nothing of the file system.
pub(crate) fn disk_look(said: &str) -> Option<DiskLook> {
    let (free, total) = said.lines().rev().find_map(|line| {
        let mut words = line.strip_prefix("disk ")?.split_whitespace();
        Some((words.next()?.parse().ok()?, words.next()?.parse().ok()?))
    })?;
    let files = |kind: &'static str| {
        said.lines().filter_map(move |line| {
            let (same, rest) = line.strip_prefix(kind)?.split_once(' ')?;
            let (grows, file) = rest.split_once(' ')?;
            Some(PoolLook {
                file: file.to_owned(),
                same: same == "1",
                grows: grows.parse().ok()?,
            })
        })
    };
    let pools = files("pool ").collect();
    let away = files("away ").next_back();
    Some(DiskLook {
        free,
        total,
        pools,
        away,
    })
}

/// What a worker's host is told of its room: a refusal when this run installs
/// the worker (`installs`) and it has less free than a worker keeps; when the
/// worker runs already, words that its machines' writes wait now, and the run
/// goes on; and when a file pool on the same file system may grow past it,
/// words that once it has, the writes wait.
pub(crate) fn disk_judged(
    worker: &str,
    layers: &str,
    look: &DiskLook,
    installs: bool,
) -> (Option<String>, Vec<String>) {
    let kept = virtax_program::kept_free::kept_free(look.total);
    if look.free < kept {
        let free = shown_under(look.free, kept);
        return match installs {
            true => (
                Some(format!(
                    "worker '{worker}' keeps its layers in {layers}, on a file system with {free} free of {}, and a worker keeps {} of it free: under that, its machines' writes wait for room and do not go on. Free room on it, or give storage.local a file system with more",
                    shown(look.total),
                    shown(kept)
                )),
                Vec::new(),
            ),
            false => (
                None,
                vec![format!(
                    "worker '{worker}' has {free} free where it keeps its layers ({layers}), under the {} it keeps free: its machines' writes wait for room now",
                    shown(kept)
                )],
            ),
        };
    }
    // The pool files on the layers' file system are judged together, by what
    // they may all still grow by; where they take the kept room already, the
    // same line says what the put_away file there takes beside them, and it
    // is not said again in the put_away file's own.
    let growing: Vec<&PoolLook> = look
        .pools
        .iter()
        .filter(|pool| pool.same && pool.grows > 0)
        .collect();
    let grows = growing
        .iter()
        .map(|pool| pool.grows)
        .fold(0, u64::saturating_add);
    if look.free.saturating_sub(grows) >= kept {
        return (None, away_said(worker, look, kept).into_iter().collect());
    }
    let pools = match growing.as_slice() {
        [pool] => format!(
            "worker '{worker}''s pool file {}, on the same file system as its layers, may still grow by {}",
            pool.file,
            shown(grows)
        ),
        pools => format!(
            "worker '{worker}''s pool files {}, on the same file system as its layers, may still grow by {} together",
            named(pools),
            shown(grows)
        ),
    };
    let beside = look
        .away
        .as_ref()
        .filter(|away| away.same && away.grows > 0);
    let left = look
        .free
        .saturating_sub(grows)
        .saturating_sub(beside.map_or(0, |away| away.grows));
    let away = beside.map_or(String::new(), |away| {
        format!(
            ", and the put_away file {} may take {} more",
            away.file,
            shown(away.grows)
        )
    });
    let grown = match (growing.as_slice(), beside) {
        ([_], None) => "it has",
        _ => "they have",
    };
    (
        None,
        vec![format!(
            "{pools}{away}, which would leave {} of the {} the worker keeps free: once {grown} grown, its machines' writes wait for room",
            shown_under(left, kept),
            shown(kept)
        )],
    )
}

/// The files of `pools`, as a sentence names them: "a, b and c".
fn named(pools: &[&PoolLook]) -> String {
    match pools.split_last() {
        Some((last, [])) => last.file.clone(),
        Some((last, rest)) => format!(
            "{} and {}",
            rest.iter()
                .map(|pool| pool.file.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            last.file
        ),
        None => String::new(),
    }
}

/// How much more than a worker keeps free its put_away file should leave
/// beside it, for what its machines write: a fixed figure.
pub(crate) const AWAY_MARGIN: u64 = 10 << 30;

/// What is said of the worker's put_away file on its layers' file system:
/// that it would leave less than the reserve and [`AWAY_MARGIN`] once made,
/// beside what its file pools there may still take, or less than the reserve
/// itself. A warning, never a refusal: the worker starts all the same.
fn away_said(worker: &str, look: &DiskLook, kept: u64) -> Option<String> {
    let away = look
        .away
        .as_ref()
        .filter(|away| away.same && away.grows > 0)?;
    let pools = look
        .pools
        .iter()
        .filter(|pool| pool.same)
        .map(|pool| pool.grows)
        .fold(0, u64::saturating_add);
    let left = look.free.saturating_sub(pools).saturating_sub(away.grows);
    if left < kept {
        return Some(format!(
            "worker '{worker}''s put_away file {}, on the same file system as its layers, may still take {}, which would leave {} of the {} the worker keeps free: once it is made, its machines' writes wait for room",
            away.file,
            shown(away.grows),
            shown_under(left, kept),
            shown(kept)
        ));
    }
    (left < kept.saturating_add(AWAY_MARGIN)).then(|| {
        format!(
            "worker '{worker}''s put_away file {}, on the same file system as its layers, may still take {}, which would leave {} free: the worker keeps {} of it free, and its machines' writes wait for room once less is free than that. Leave more room than that for what they write, {} at the least, or give put_away a smaller size or another file system",
            away.file,
            shown(away.grows),
            shown(left),
            shown(kept),
            shown(AWAY_MARGIN)
        )
    })
}
