//! What virtax keeps on a host is root's alone: install-node.sh closes what a node keeps, whatever modes it finds
//! there, before any unit starts, and leaves the one way in a host service's own user needs.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

fn function(name: &str) -> &'static str {
    crate::up::install_node_function(name).unwrap_or_else(|| panic!("install-node.sh has {name}"))
}

/// Runs install-node.sh's `keep_to_root` over `keep` and `run`, as a worker's run does when `worker`: what it said.
fn keep_to_root(keep: &Path, run: &Path, worker: bool) -> String {
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\nsay() {{ printf '%s\\n' \"$*\"; }}\n{}\n{}\nkeep_to_root {} {} {}",
            function("close_to_others"),
            function("keep_to_root"),
            keep.display(),
            run.display(),
            u8::from(worker)
        ))
        .output()
        .expect("bash runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
        .permissions()
        .mode()
        & 0o7777
}

fn made(path: &Path, mode: u32) {
    match path.extension() {
        Some(_) => {
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("its directory");
            std::fs::write(path, b"kept").expect("a file");
        }
        None => std::fs::create_dir_all(path).expect("a directory"),
    }
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("its mode");
}

/// A worker's keep whose directories are 0755 and files 0644, but for a host service's own directory, 0700.
fn open_keep(root: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let (keep, run) = (root.join("var/lib/virtax"), root.join("run/virtax"));
    open_keep_at(&keep, &run);
    (keep, run)
}

fn open_keep_at(keep: &Path, run: &Path) {
    for (path, mode) in [
        ("worker/scratch", 0o755),
        ("worker/held.json", 0o644),
        ("worker/state.sqlite", 0o644),
        ("storage/store", 0o755),
        ("control/state.sqlite", 0o644),
        ("ingress/log", 0o755),
        ("away/memory.img", 0o644),
        ("services/guest/s", 0o755),
        ("services/host-pids/.started", 0o755),
        ("services/host/echo/files", 0o755),
        ("services/host/echo/config.json", 0o640),
        ("services/host/echo", 0o700),
        ("services/host", 0o755),
        ("services", 0o755),
        ("pool.img", 0o644),
        ("put-away.img", 0o644),
        ("installed-server-version-worker.txt", 0o644),
        (".reading.abc", 0o700),
    ] {
        made(&keep.join(path), mode);
    }
    for (path, mode) in [
        ("storage/link.sock", 0o755),
        ("vmm/m-1", 0o755),
        ("worker/control.sock", 0o755),
        ("assets/kernel.img", 0o644),
    ] {
        made(&run.join(path), mode);
    }
    std::fs::set_permissions(keep, std::fs::Permissions::from_mode(0o755)).expect("keep");
}

/// A node's keep of 0755 directories and 0644 files is closed: nothing in
/// it but the way to a host service's own directory may be entered by anyone but root, and that way is passed
/// through, never listed. A host service's own directory, and what is in what is closed, are left as they are; a
/// second run changes nothing.
#[test]
fn a_node_s_keep_is_closed_but_for_the_way_to_each_host_service_s_own_directory() {
    let root = TempDir::new().expect("a root");
    let (keep, run) = open_keep(root.path());
    keep_to_root(&keep, &run, true);
    let expected = [
        ("", 0o711),
        ("worker", 0o700),
        ("storage", 0o700),
        ("control", 0o700),
        ("ingress", 0o700),
        ("away", 0o700),
        ("pool.img", 0o600),
        ("put-away.img", 0o600),
        ("installed-server-version-worker.txt", 0o600),
        (".reading.abc", 0o700),
        ("services", 0o711),
        ("services/host", 0o711),
        ("services/guest", 0o700),
        ("services/host-pids", 0o700),
        ("services/host/echo", 0o700),
        ("services/host/echo/files", 0o755),
        ("worker/held.json", 0o644),
    ];
    let seen = || {
        expected
            .iter()
            .map(|(path, _)| (*path, mode(&keep.join(path))))
            .chain([
                ("run storage", mode(&run.join("storage"))),
                ("run vmm", mode(&run.join("vmm"))),
                ("run worker", mode(&run.join("worker"))),
                ("run assets", mode(&run.join("assets"))),
            ])
            .collect::<Vec<_>>()
    };
    assert_eq!(
        seen(),
        expected
            .iter()
            .copied()
            .chain([
                ("run storage", 0o700),
                ("run vmm", 0o700),
                ("run worker", 0o700),
                ("run assets", 0o700),
            ])
            .collect::<Vec<_>>()
    );
    keep_to_root(&keep, &run, true);
    assert_eq!(seen()[..2], [("", 0o711), ("worker", 0o700)]);
}

/// A worker's first run makes the way to its host services before the worker starts under its unit's umask, which
/// would make it root's alone; a control node's or an ingress node's makes none, and on a single node, where all
/// three run on one host, leaves it as the worker's made it.
#[test]
fn a_worker_s_first_run_makes_the_way_to_its_host_services_and_no_other_node_s_does() {
    let root = TempDir::new().expect("a root");
    let (keep, run) = (root.path().join("keep"), root.path().join("run"));
    std::fs::create_dir_all(&keep).expect("keep");
    keep_to_root(&keep, &run, false);
    assert!(!keep.join("services").exists());
    assert_eq!(mode(&keep), 0o711);
    keep_to_root(&keep, &run, true);
    assert_eq!(
        [
            mode(&keep.join("services")),
            mode(&keep.join("services/host"))
        ],
        [0o711, 0o711]
    );
    // A single node's control and ingress runs, on the same host after its worker's, keep the way as it is.
    keep_to_root(&keep, &run, false);
    assert_eq!(
        [
            mode(&keep.join("services")),
            mode(&keep.join("services/host"))
        ],
        [0o711, 0o711],
        "a single node's other runs"
    );
}

/// The user a host service runs as in the test, and another user of the host.
const SERVICE: u32 = 65_534;
const SOMEONE_ELSE: u32 = 65_533;

fn sh(script: &str) -> String {
    let output = Command::new("sh")
        .arg("-c")
        .arg(script)
        .output()
        .expect("sh runs");
    assert!(
        output.status.success(),
        "{script}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// What `user` can read under `paths`, as every name root finds there: the directories it may list and the files it
/// may read.
fn read_by(user: u32, paths: &[&Path]) -> Vec<String> {
    let found = sh(&format!(
        "find {} -mindepth 0",
        paths
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(" ")
    ));
    let listed = std::env::temp_dir().join(format!("vxkeep-found-{}", std::process::id()));
    std::fs::write(&listed, &found).expect("the names found");
    std::fs::set_permissions(&listed, std::fs::Permissions::from_mode(0o644)).expect("readable");
    let read = sh(&format!(
        "setpriv --reuid={user} --regid={user} --clear-groups sh -c 'while IFS= read -r path; do \
         if [ -d \"$path\" ]; then ls \"$path\" >/dev/null 2>&1 && echo \"$path\"; \
         elif [ -S \"$path\" ]; then :; \
         else cat \"$path\" >/dev/null 2>&1 && echo \"$path\"; fi; done; true' < {}",
        listed.display()
    ));
    let _ = std::fs::remove_file(&listed);
    read.lines().map(str::to_owned).collect()
}

/// A unit of the test's own made of the release's `unit`: its lines for the directories systemd makes and for the
/// umask, with `name` in place of virtax, and a program that makes a directory and files in its state directory.
fn unit_of(unit: &str, name: &str) -> String {
    let kept: Vec<String> = unit
        .lines()
        .filter(|line| {
            ["UMask=", "StateDirectory", "RuntimeDirectory"]
                .iter()
                .any(|key| line.starts_with(key))
        })
        .map(|line| line.replace("virtax/", &format!("{name}/")))
        .collect();
    format!(
        "[Service]\nType=simple\n{}\nExecStart=/bin/sh -c 'mkdir -p \"$STATE_DIRECTORY/made\"; echo x > \"$STATE_DIRECTORY/made/file\"; echo y > \"$STATE_DIRECTORY/top\"; exec sleep infinity'\n",
        kept.join("\n")
    )
}

/// On a host whose keep has 0755 directories and 0644 files when the installer comes: the
/// keep is closed before any unit of ours starts, systemd keeps each unit's directories so at every start and
/// restart, and what each program makes there has no bit for anyone else. Walked as another user of the host,
/// nothing under the keep and the runtime directories can be read; walked as a host service's own user, its own
/// directory alone. Skipped, and said, on a machine that no systemd manages.
#[test]
#[ignore = "needs root and a machine systemd manages: ./check runs it with sudo"]
fn as_root_a_node_brought_to_this_release_keeps_nothing_another_user_can_read() {
    let test = "as_root_a_node_brought_to_this_release_keeps_nothing_another_user_can_read";
    if !Path::new("/run/systemd/system").is_dir() {
        crate::stubs::say_skipped(&format!("SKIPPED {test}: no systemd manages this machine"));
        return;
    }
    let name = format!("vxkeep-{}", std::process::id());
    let (keep, run) = (
        Path::new("/var/lib").join(&name),
        Path::new("/run").join(&name),
    );
    let units = [
        (
            "worker",
            include_str!("../node/systemd/virtax-worker.service"),
        ),
        (
            "storage",
            include_str!("../node/systemd/virtax-storage.service"),
        ),
        (
            "control",
            include_str!("../node/systemd/virtax-control.service"),
        ),
        (
            "ingress",
            include_str!("../node/systemd/virtax-ingress.service"),
        ),
    ];
    let unit_path =
        |role: &str| Path::new("/run/systemd/system").join(format!("{name}-{role}.service"));
    let clean = || {
        for (role, _) in units {
            let _ = Command::new("systemctl")
                .args(["stop", &format!("{name}-{role}.service")])
                .status();
            let _ = std::fs::remove_file(unit_path(role));
        }
        let _ = Command::new("systemctl").arg("daemon-reload").status();
        let _ = std::fs::remove_dir_all(&keep);
        let _ = std::fs::remove_dir_all(&run);
    };
    open_keep_at(&keep, &run);
    let own = keep.join("services/host/echo");
    std::fs::write(own.join("files/served"), b"its own").expect("a file of its own");
    sh(&format!("chown -R {SERVICE}:{SERVICE} {}", own.display()));
    keep_to_root(&keep, &run, true);
    for (role, unit) in units {
        std::fs::write(unit_path(role), unit_of(unit, &name)).expect("the unit");
    }
    sh("systemctl daemon-reload");
    for round in ["started", "restarted"] {
        for (role, _) in units {
            let verb = match round {
                "started" => "start",
                _ => "restart",
            };
            sh(&format!("systemctl {verb} {name}-{role}.service"));
        }
        for _ in 0..100 {
            if units
                .iter()
                .all(|(role, _)| keep.join(role).join("top").exists())
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let modes: Vec<(String, u32)> = units
            .iter()
            .map(|(role, _)| (format!("{round} {role}"), mode(&keep.join(role))))
            .chain(
                ["storage", "vmm"]
                    .map(|kind| (format!("{round} run {kind}"), mode(&run.join(kind)))),
            )
            .chain([(
                format!("{round} worker/top"),
                mode(&keep.join("worker/top")),
            )])
            .collect();
        let wanted: Vec<(String, u32)> = modes
            .iter()
            .map(|(what, _)| {
                let mode = if what.ends_with("/top") { 0o600 } else { 0o700 };
                (what.clone(), mode)
            })
            .collect();
        if modes != wanted {
            clean();
        }
        assert_eq!(modes, wanted);
    }
    let someone = read_by(SOMEONE_ELSE, &[&keep, &run]);
    let service = read_by(SERVICE, &[&keep, &run]);
    clean();
    assert_eq!(someone, Vec::<String>::new(), "another user reads nothing");
    let own = own.display().to_string();
    assert!(
        service.iter().all(|path| path.starts_with(&own))
            && service.contains(&format!("{own}/files/served")),
        "the service's user reads its own directory alone: {service:?}"
    );
}

/// install-node.sh closes the keep first, before it fetches, installs or starts anything, and again at its end, once
/// what the run made there is in place.
#[test]
fn install_node_closes_the_keep_before_anything_else_and_again_at_its_end() {
    let script = include_str!("../node/install-node.sh");
    let call = "keep_to_root /var/lib/virtax /run/virtax \"$([ \"$role\" = worker ] && echo 1 || echo 0)\"\n";
    let made = "mkdir -p /etc/virtax /var/lib/virtax /usr/share/virtax\nchmod 0700 /etc/virtax\n";
    assert!(script.contains(&format!("{made}{call}")), "first");
    assert!(script.ends_with(call), "last");
    assert_eq!(script.matches(call).count(), 2);
}

/// A name in the keep that refuses its mode (here a link to a file of root's, which no other user may change; on a
/// host, a file system without modes or an export that squashes root) is said in install-node.sh's words, and the run
/// goes on and closes the rest. Skipped, and said, as root, who may change that file.
#[test]
fn a_name_in_the_keep_that_cannot_be_closed_is_said_and_the_run_goes_on() {
    let test = "a_name_in_the_keep_that_cannot_be_closed_is_said_and_the_run_goes_on";
    if std::os::unix::fs::MetadataExt::uid(&std::fs::metadata("/proc/self").expect("self")) == 0 {
        crate::stubs::say_skipped(&format!(
            "SKIPPED {test}: root may change the file it is refused"
        ));
        return;
    }
    let root = TempDir::new().expect("a root");
    let (keep, run) = open_keep(root.path());
    std::os::unix::fs::symlink("/etc/hostname", keep.join("theirs")).expect("a link");
    let said = keep_to_root(&keep, &run, true);
    assert!(
        said.contains(&format!(
            "{} could not be closed to other users of this host: chmod: ",
            keep.join("theirs").display()
        )) && said
            .trim_end()
            .ends_with("; what virtax keeps there can be read by them"),
        "{said}"
    );
    assert_eq!(said.lines().count(), 1, "{said}");
    assert_eq!(
        [
            mode(&keep),
            mode(&keep.join("worker")),
            mode(&run.join("vmm"))
        ],
        [0o711, 0o700, 0o700],
        "the rest is closed"
    );
}

/// `up`'s look at the release a host runs reads its install's record, which is root's alone, through sudo: a user
/// that is not root, as the cluster file's ssh user usually is, reads it so. Here the record is kept from this test's
/// own user, and a stand-in sudo alone may read it.
#[test]
fn the_release_a_host_runs_is_read_through_sudo_by_a_user_that_is_not_root() {
    let root = TempDir::new().expect("a root");
    let (keep, bin) = (root.path().join("keep"), root.path().join("bin"));
    std::fs::create_dir_all(&keep).expect("keep");
    std::fs::create_dir_all(&bin).expect("bin");
    let record = keep.join("installed-server-version-worker");
    std::fs::write(&record, "0.1.28\nsums\n").expect("the record");
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o000)).expect("closed");
    crate::stubs::executable(
        &bin.join("sudo"),
        &format!(
            "#!/bin/sh\n[ \"$1\" = -n ] && shift\nchmod 0600 {record}\n\"$@\"\nstatus=$?\nchmod 0000 {record}\nexit $status\n",
            record = record.display()
        ),
    );
    let look = crate::up::release_look(&keep.display().to_string(), "worker");
    let output = Command::new("sh")
        .arg("-c")
        .arg(&look)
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
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "0.1.28",
        "{look}"
    );
}
