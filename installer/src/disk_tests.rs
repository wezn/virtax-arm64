//! A worker's host is judged by the room of the file system its layers are on
//! (installer:enoughDisk), as its host answers the preflight's look.

use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

use crate::disk::{DiskLook, disk_check, disk_judged, disk_look};

const GIB: u64 = 1 << 30;

/// A host's answers to the look: the layers' file system free and of what
/// size, the device it is on, and the device and held bytes of a pool file.
struct Host {
    free: u64,
    total: u64,
    pool_device: u32,
    pool_held: u64,
}

/// What the host says to the look, run by sh against stand-ins for `sudo`
/// (which runs what it is given) and `stat` (which answers as `host`), for a
/// worker whose layers are in `dir`/storage and whose file pools are `pools`.
fn looked(dir: &Path, host: &Host, pools: &[(&str, u64)]) -> String {
    looked_with(dir, host, pools, None)
}

/// [`looked`], with the worker's put_away file and its size beside its pools.
fn looked_with(
    dir: &Path,
    host: &Host,
    pools: &[(&str, u64)],
    away: Option<(&str, u64)>,
) -> String {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    crate::stubs::executable(
        &bin.join("sudo"),
        "#!/bin/sh\n[ \"$1\" = -n ] && shift\nexec \"$@\"\n",
    );
    crate::stubs::executable(
        &bin.join("stat"),
        &format!(
            "#!/bin/sh\ncase \"$1 $2 $3\" in\n\"-f -c %a %S %b\") echo \"{} 4096 {}\" ;;\n\"-c %d \"*) case \"$3\" in *pools*) echo {} ;; *) echo 2049 ;; esac ;;\n\"-c %b %B \"*) echo \"{} 512\" ;;\n*) exit 1 ;;\nesac\n",
            host.free / 4096,
            host.total / 4096,
            host.pool_device,
            host.pool_held / 512,
        ),
    );
    let layers = dir.join("storage").display().to_string();
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!("set -eu\n{}", disk_check(&layers, pools, away)))
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("sh runs");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).expect("text")
}

fn judged(host: &Host, pools: &[(&str, u64)], installs: bool) -> (Option<String>, Vec<String>) {
    let dir = TempDir::new().expect("a directory");
    std::fs::create_dir_all(dir.path().join("pools")).expect("the pools' directory");
    let pools: Vec<(String, u64)> = pools
        .iter()
        .map(|(file, size)| (dir.path().join(file).display().to_string(), *size))
        .collect();
    if host.pool_held > 0 {
        for (file, _) in &pools {
            std::fs::write(file, "").expect("a pool file that holds something");
        }
    }
    let given: Vec<(&str, u64)> = pools
        .iter()
        .map(|(file, size)| (file.as_str(), *size))
        .collect();
    let said = looked(dir.path(), host, &given);
    let look = disk_look(&said).unwrap_or_else(|| panic!("the host said its room: {said}"));
    disk_judged("worker-0", "/var/lib/virtax/storage", &look, installs)
}

const SHORT: Host = Host {
    free: 13 * GIB,
    total: 72 * GIB,
    pool_device: 2049,
    pool_held: 0,
};

#[test]
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
fn a_worker_this_run_installs_with_less_free_than_a_worker_keeps_is_refused() {
    let (refused, said) = judged(&SHORT, &[], true);
    assert_eq!(
        refused.as_deref(),
        Some(
            "worker 'worker-0' keeps its layers in /var/lib/virtax/storage, on a file system with 13 GiB free of 72 GiB, and a worker keeps 20 GiB of it free: under that, its machines' writes wait for room and do not go on. Free room on it, or give storage.local a file system with more"
        )
    );
    assert!(said.is_empty());
}

#[test]
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
fn a_worker_that_runs_already_is_taken_and_told_that_its_machines_writes_wait_now() {
    let (refused, said) = judged(&SHORT, &[("pools/pool.img", 16 * GIB)], false);
    assert!(refused.is_none());
    assert_eq!(
        said,
        [
            "worker 'worker-0' has 13 GiB free where it keeps its layers (/var/lib/virtax/storage), under the 20 GiB it keeps free: its machines' writes wait for room now"
        ]
    );
}

#[test]
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
fn a_file_pool_on_the_same_file_system_whose_growing_would_leave_less_is_said() {
    let room = |free, pool_device, pool_held| Host {
        free,
        total: 200 * GIB,
        pool_device,
        pool_held,
    };
    let pools = [("pools/pool.img", 16 * GIB)];
    let (refused, said) = judged(&room(30 * GIB, 2049, 0), &pools, true);
    assert!(refused.is_none());
    let pool = said.first().expect("said");
    assert!(
        pool.starts_with("worker 'worker-0''s pool file /")
            && pool.ends_with(
                "/pools/pool.img, on the same file system as its layers, may still grow by 16 GiB, which would leave 14 GiB of the 20 GiB the worker keeps free: once it has grown, its machines' writes wait for room"
            ),
        "{pool}"
    );
    let (_, said) = judged(&room(30 * GIB, 2049, 12 * GIB), &pools, true);
    assert!(
        said.is_empty(),
        "what the pool file holds already takes nothing more: {said:?}"
    );
    let (_, said) = judged(&room(40 * GIB, 2049, 0), &pools, true);
    assert!(said.is_empty(), "room enough once it has grown: {said:?}");
    let (_, said) = judged(&room(30 * GIB, 2050, 0), &pools, true);
    assert!(
        said.is_empty(),
        "a pool file on another file system takes none of this one's: {said:?}"
    );
}

#[test]
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
fn a_host_whose_look_says_nothing_is_not_judged() {
    let dir = TempDir::new().expect("a directory");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    crate::stubs::executable(
        &bin.join("sudo"),
        "#!/bin/sh\n[ \"$1\" = -n ] && shift\nexec \"$@\"\n",
    );
    crate::stubs::executable(&bin.join("stat"), "#!/bin/sh\nexit 1\n");
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\n{}",
            disk_check(
                "/var/lib/virtax/storage",
                &[("/var/lib/virtax/pool.img", GIB)],
                None
            )
        ))
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("sh runs");
    assert!(
        output.status.success(),
        "the look never fails the preflight: {output:?}"
    );
    assert_eq!(disk_look(&String::from_utf8_lossy(&output.stdout)), None);
}

#[test]
fn the_reserve_is_the_storage_server_s_own_figure_two_percent_of_a_large_disk() {
    let look = disk_look("disk 30000000000 3000000000000\n").expect("said");
    let kept = virtax_program::kept_free::kept_free(3_000_000_000_000);
    assert!(kept > 20 * GIB, "2% of 3 TB is more than 20 GiB");
    let (refused, _) = disk_judged("worker-0", "/data/storage", &look, true);
    assert!(
        refused.is_some_and(|refused| refused.contains("and a worker keeps 55.9 GiB of it free")),
        "the storage server's own reserve, not a copy of its numbers"
    );
    let _: DiskLook = look;
}

#[test]
fn a_figure_under_what_a_worker_keeps_never_reads_as_that_figure() {
    const MIB: u64 = 1 << 20;
    let look = disk_look(&format!("disk {} {}\n", 20 * GIB - MIB, 72 * GIB)).expect("said");
    let (refused, _) = disk_judged("worker-0", "/var/lib/virtax/storage", &look, true);
    assert!(
        refused.as_deref().is_some_and(|refused| refused.contains(
            "on a file system with 20479 MiB free of 72 GiB, and a worker keeps 20 GiB of it free"
        )),
        "{refused:?}"
    );
    let (_, said) = disk_judged("worker-0", "/var/lib/virtax/storage", &look, false);
    assert!(said[0].contains("has 20479 MiB free where"), "{said:?}");
    let pooled = disk_look(&format!(
        "disk {} {}\npool 1 {} /var/lib/virtax/pool.img\n",
        36 * GIB,
        200 * GIB,
        16 * GIB + MIB
    ))
    .expect("said");
    let (_, said) = disk_judged("worker-0", "/var/lib/virtax/storage", &pooled, true);
    assert!(
        said[0].contains("which would leave 20479 MiB of the 20 GiB"),
        "{said:?}"
    );
    let far = disk_look(&format!("disk {} {}\n", 13 * GIB + 990 * MIB, 72 * GIB)).expect("said");
    let (refused, _) = disk_judged("worker-0", "/var/lib/virtax/storage", &far, true);
    assert!(
        refused
            .as_deref()
            .is_some_and(|refused| refused.contains("with 13.9 GiB free of 72 GiB")),
        "rounded down to its tenth, not up to 14: {refused:?}"
    );
}

/// The look of #2485's host: 61 GiB free of 98 GiB where the layers are, and
/// a put_away file on the same file system that may still take `away`.
fn put_away(free: u64, away: u64, same: bool) -> DiskLook {
    disk_look(&format!(
        "disk {} {}\naway {} {} /var/lib/virtax/away/memory\n",
        free,
        98 * GIB,
        u8::from(same),
        away
    ))
    .expect("said")
}

#[test]
fn a_put_away_file_that_leaves_little_above_the_reserve_is_warned_of() {
    let (refused, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &put_away(61 * GIB, 40 * GIB, true),
        true,
    );
    assert_eq!(refused, None, "a warning, never a refusal");
    assert_eq!(
        said,
        [
            "worker 'worker-0''s put_away file /var/lib/virtax/away/memory, on the same file system as its layers, may still take 40 GiB, which would leave 21 GiB free: the worker keeps 20 GiB of it free, and its machines' writes wait for room once less is free than that. Leave more room than that for what they write, 10 GiB at the least, or give put_away a smaller size or another file system"
        ]
    );
}

#[test]
fn a_put_away_file_that_would_take_the_reserve_itself_says_so() {
    let (refused, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &put_away(50 * GIB, 40 * GIB, true),
        true,
    );
    assert_eq!(refused, None);
    assert!(
        said.len() == 1
            && said[0].contains("may still take 40 GiB, which would leave 10 GiB of the 20 GiB the worker keeps free: once it is made, its machines' writes wait for room"),
        "{said:?}"
    );
}

#[test]
fn a_put_away_file_with_room_enough_or_elsewhere_is_not_warned_of() {
    for (look, why) in [
        (
            put_away(71 * GIB, 40 * GIB, true),
            "31 GiB left: the reserve and 11 GiB more",
        ),
        (
            put_away(61 * GIB, 40 * GIB, false),
            "on another file system",
        ),
        (
            put_away(61 * GIB, 0, true),
            "made already: it takes nothing more",
        ),
    ] {
        let (refused, said) = disk_judged("worker-0", "/var/lib/virtax/storage", &look, true);
        assert!(refused.is_none() && said.is_empty(), "{why}: {said:?}");
    }
}

#[test]
fn a_pool_file_and_a_put_away_file_are_counted_together() {
    let look = disk_look(&format!(
        "disk {} {}\npool 1 {} /var/lib/virtax/pool.img\naway 1 {} /var/lib/virtax/away/memory\n",
        61 * GIB,
        98 * GIB,
        10 * GIB,
        25 * GIB
    ))
    .expect("said");
    let (_, said) = disk_judged("worker-0", "/var/lib/virtax/storage", &look, true);
    assert!(
        said.len() == 1 && said[0].contains("may still take 25 GiB, which would leave 26 GiB free"),
        "the pool's 10 GiB is counted before the put_away file's: {said:?}"
    );
}

#[test]
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
fn the_look_says_the_put_away_file_beside_the_pools() {
    let dir = TempDir::new().expect("a directory");
    std::fs::create_dir_all(dir.path().join("away")).expect("the file's directory");
    let host = Host {
        free: 61 * GIB,
        total: 98 * GIB,
        pool_device: 2049,
        pool_held: 0,
    };
    let file = dir.path().join("away/memory").display().to_string();
    let said = looked_with(dir.path(), &host, &[], Some((&file, 40 * GIB)));
    assert!(
        said.contains(&format!("away 1 {} {file}", 40 * GIB)),
        "{said}"
    );
}

/// A look of a file system with `free` of 98 GiB where the layers are, with
/// the pool files `pools` (each with what it may still grow by) on it, and a
/// put_away file there that may still take `away`, where it is given.
fn pools_on_it(free: u64, pools: &[(&str, u64)], away: Option<u64>) -> DiskLook {
    let mut said = format!("disk {free} {}\n", 98 * GIB);
    for (file, grows) in pools {
        said.push_str(&format!("pool 1 {grows} {file}\n"));
    }
    if let Some(away) = away {
        said.push_str(&format!("away 1 {away} /var/lib/virtax/away/memory\n"));
    }
    disk_look(&said).expect("said")
}

#[test]
fn several_pool_files_on_the_layers_file_system_are_judged_together() {
    let two = [
        ("/var/lib/virtax/a.img", 16 * GIB),
        ("/var/lib/virtax/b.img", 16 * GIB),
    ];
    let (refused, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(40 * GIB, &two, None),
        true,
    );
    assert_eq!(refused, None, "a warning, never a refusal");
    assert_eq!(
        said,
        [
            "worker 'worker-0''s pool files /var/lib/virtax/a.img and /var/lib/virtax/b.img, on the same file system as its layers, may still grow by 32 GiB together, which would leave 8 GiB of the 20 GiB the worker keeps free: once they have grown, its machines' writes wait for room"
        ],
        "though each alone would leave 24 GiB"
    );
    let three = [
        ("/var/lib/virtax/a.img", 8 * GIB),
        ("/var/lib/virtax/b.img", 8 * GIB),
        ("/var/lib/virtax/c.img", 8 * GIB),
    ];
    let (_, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(40 * GIB, &three, None),
        true,
    );
    assert!(
        said.len() == 1
            && said[0].contains(
                "pool files /var/lib/virtax/a.img, /var/lib/virtax/b.img and /var/lib/virtax/c.img, on the same file system as its layers, may still grow by 24 GiB together, which would leave 16 GiB of"
            ),
        "{said:?}"
    );
    let (_, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(60 * GIB, &two, None),
        true,
    );
    assert!(said.is_empty(), "both fit: {said:?}");
}

#[test]
fn of_several_pool_files_one_that_may_still_grow_is_said_in_one_pool_s_words() {
    let pools = [
        ("/var/lib/virtax/a.img", 32 * GIB),
        ("/var/lib/virtax/b.img", 0),
    ];
    let (_, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(40 * GIB, &pools, None),
        true,
    );
    assert_eq!(
        said,
        [
            "worker 'worker-0''s pool file /var/lib/virtax/a.img, on the same file system as its layers, may still grow by 32 GiB, which would leave 8 GiB of the 20 GiB the worker keeps free: once it has grown, its machines' writes wait for room"
        ],
        "one that takes nothing more is not named"
    );
}

#[test]
fn pool_files_that_take_the_kept_room_already_are_said_once_with_the_put_away_file_s_share() {
    let two = [
        ("/var/lib/virtax/a.img", 16 * GIB),
        ("/var/lib/virtax/b.img", 16 * GIB),
    ];
    let (_, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(40 * GIB, &two, Some(5 * GIB)),
        true,
    );
    assert_eq!(
        said,
        [
            "worker 'worker-0''s pool files /var/lib/virtax/a.img and /var/lib/virtax/b.img, on the same file system as its layers, may still grow by 32 GiB together, and the put_away file /var/lib/virtax/away/memory may take 5 GiB more, which would leave 3 GiB of the 20 GiB the worker keeps free: once they have grown, its machines' writes wait for room"
        ],
        "said once, with the put_away file's share in what is left"
    );
    let one = [("/var/lib/virtax/a.img", 32 * GIB)];
    let (_, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(40 * GIB, &one, Some(5 * GIB)),
        true,
    );
    assert_eq!(
        said,
        [
            "worker 'worker-0''s pool file /var/lib/virtax/a.img, on the same file system as its layers, may still grow by 32 GiB, and the put_away file /var/lib/virtax/away/memory may take 5 GiB more, which would leave 3 GiB of the 20 GiB the worker keeps free: once they have grown, its machines' writes wait for room"
        ]
    );
    let (_, said) = disk_judged(
        "worker-0",
        "/var/lib/virtax/storage",
        &pools_on_it(60 * GIB, &two, Some(10 * GIB)),
        true,
    );
    assert!(
        said.len() == 1
            && said[0].contains("put_away file /var/lib/virtax/away/memory")
            && said[0].contains("may still take 10 GiB, which would leave 18 GiB of the 20 GiB"),
        "where the pools leave enough, the put_away file is said in its own words: {said:?}"
    );
}

#[test]
fn sizes_whose_sum_overflows_are_judged_as_taking_everything() {
    let huge = [
        ("/var/lib/virtax/a.img", u64::MAX),
        ("/var/lib/virtax/b.img", u64::MAX),
    ];
    for away in [None, Some(u64::MAX)] {
        let (refused, said) = disk_judged(
            "worker-0",
            "/var/lib/virtax/storage",
            &pools_on_it(40 * GIB, &huge, away),
            true,
        );
        assert!(
            refused.is_none()
                && said.len() == 1
                && said[0].contains("pool files /var/lib/virtax/a.img and /var/lib/virtax/b.img"),
            "never wrapped to leave plenty: {said:?}"
        );
    }
    let look = disk_look(&format!(
        "disk {} {}\npool 1 {} /var/lib/virtax/a.img\npool 1 {} /var/lib/virtax/b.img\naway 1 {} /var/lib/virtax/away/memory\n",
        40 * GIB,
        98 * GIB,
        GIB,
        GIB,
        u64::MAX
    ))
    .expect("said");
    let (_, said) = disk_judged("worker-0", "/var/lib/virtax/storage", &look, true);
    assert!(
        said.len() == 1 && said[0].contains("put_away file /var/lib/virtax/away/memory"),
        "{said:?}"
    );
}
