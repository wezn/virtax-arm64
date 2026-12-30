use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use tempfile::TempDir;

const STORAGE_UNIT: &str = include_str!("../node/systemd/virtax-storage.service");
const WORKER_UNIT: &str = include_str!("../node/systemd/virtax-worker.service");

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

fn without(text: &str, keys: &[&str]) -> String {
    text.lines()
        .filter(|line| !keys.iter().any(|key| line.starts_with(key)))
        .map(|line| format!("{line}\n"))
        .collect()
}

#[test]
fn the_worker_waits_for_its_storage_server_and_tries_again_without_end_and_storage_pulls_nothing() {
    for unit in [STORAGE_UNIT, WORKER_UNIT] {
        for line in [
            "StartLimitIntervalSec=0",
            "Restart=on-failure",
            "RestartSteps=10",
            "RestartMaxDelaySec=60s",
        ] {
            assert!(unit.lines().any(|seen| seen == line), "{line}: {unit}");
        }
    }
    assert!(
        STORAGE_UNIT
            .lines()
            .any(|line| line == "Wants=network-online.target"),
        "{STORAGE_UNIT}"
    );
    assert!(
        !STORAGE_UNIT.contains("virtax-worker.service"),
        "{STORAGE_UNIT}"
    );
    assert!(
        WORKER_UNIT
            .lines()
            .any(|line| line == "Wants=network-online.target virtax-storage.service")
            && WORKER_UNIT
                .lines()
                .any(|line| line == "After=network-online.target virtax-storage.service")
            && !WORKER_UNIT.contains("Requires="),
        "{WORKER_UNIT}"
    );
    let waits = WORKER_UNIT
        .lines()
        .position(|line| line.starts_with("ExecStartPre=/bin/sh -c 'for _ in $(seq 1 300); do systemctl is-active --quiet virtax-storage.service && [ -S /run/virtax/storage/link.sock ] && [ -S /run/virtax/storage/blocks.sock ] && exit 0;"));
    let starts = WORKER_UNIT
        .lines()
        .position(|line| line.starts_with("ExecStart="));
    assert!(
        matches!((waits, starts), (Some(waits), Some(starts)) if waits < starts),
        "{WORKER_UNIT}"
    );
}

/// A disk meant to be mounted at the storage server's default local store
/// that did not mount holds the server back, rather than leaving it the
/// empty directory its unit's StateDirectory would make, which reads as a
/// store new to it.
#[test]
fn the_storage_server_waits_for_a_mount_of_its_local_store() {
    assert!(
        STORAGE_UNIT
            .lines()
            .any(|line| line == "RequiresMountsFor=/var/lib/virtax/storage"),
        "{STORAGE_UNIT}"
    );
    assert!(
        STORAGE_UNIT
            .lines()
            .any(|line| line == "StateDirectory=virtax/storage"),
        "the path it waits for is the one its StateDirectory makes: {STORAGE_UNIT}"
    );
}

/// What the storage server keeps of machines is root's alone: the unit's
/// own directories, and whatever it makes before its program sets its own
/// mask, are private to root.
#[test]
fn the_storage_server_makes_what_it_keeps_private_to_root() {
    for line in [
        "UMask=0077",
        "StateDirectoryMode=0700",
        "RuntimeDirectoryMode=0700",
    ] {
        assert!(
            STORAGE_UNIT.lines().any(|unit| unit == line),
            "{line}: {STORAGE_UNIT}"
        );
    }
}

/// The two units as the installer writes them, under this machine's own
/// systemd, each named for this test alone and with stand-in programs: a
/// storage server whose pool target is not reachable yet fails, is started
/// again by systemd until the target answers, and the worker, which waits for
/// its sockets, is up once the storage server is. A worker stopped on purpose
/// stays stopped through a restart of the storage server and through
/// systemd's own restart of it after it died, and a worker that runs goes on
/// running when the storage server stops under it. Skipped, and said, on a
/// machine that no systemd manages.
#[test]
#[ignore = "needs root and a machine systemd manages: ./check runs it with sudo"]
fn as_root_a_storage_server_whose_target_comes_late_brings_the_worker_up_when_it_starts() {
    let test =
        "as_root_a_storage_server_whose_target_comes_late_brings_the_worker_up_when_it_starts";
    if !Path::new("/run/systemd/system").is_dir() {
        let line = format!("SKIPPED {test}: no systemd manages this machine");
        crate::stubs::say_skipped(&line);
        return;
    }
    let units = Path::new("/run/systemd/system");
    let own = format!("vxstorage-{}", std::process::id());
    let dir = TempDir::new().expect("a directory");
    let at = dir.path().display().to_string();
    let reachable = dir.path().join("reachable");
    let storage_program = dir.path().join("storage");
    std::fs::write(
        &storage_program,
        format!(
            "#!/bin/sh\n[ -e {reachable} ] || {{ echo 'the target is not reachable yet' >&2; exit 1; }}\n\
             rm -f {at}/link.sock {at}/blocks.sock\n\
             exec python3 -c 'import socket, sys, time\nkept = []\nfor path in sys.argv[1:]:\n    s = socket.socket(socket.AF_UNIX)\n    s.bind(path)\n    s.listen()\n    kept.append(s)\ntime.sleep(1e9)' {at}/link.sock {at}/blocks.sock\n",
            reachable = reachable.display()
        ),
    )
    .expect("the storage stand-in");
    sh(&format!("chmod 0755 {}", storage_program.display()));
    let named = |text: &str| {
        text.replace("virtax-storage.service", &format!("{own}-storage.service"))
            .replace("virtax-worker.service", &format!("{own}-worker.service"))
            .replace("/run/virtax/storage/", &format!("{at}/"))
    };
    let storage = without(
        &named(STORAGE_UNIT),
        &["RuntimeDirectory", "StateDirectory", "ExecStart="],
    )
    .replace(
        "[Service]\n",
        &format!("[Service]\nExecStart={}\n", storage_program.display()),
    );
    let worker = without(
        &named(WORKER_UNIT),
        &[
            "RuntimeDirectory",
            "StateDirectory",
            "EnvironmentFile",
            "ExecStartPre=/sbin/modprobe",
            "ExecStart=",
        ],
    )
    .replace("[Service]\n", "[Service]\nExecStart=/bin/sleep infinity\n");
    assert!(
        storage.contains(&format!(
            "ExecStartPost=/bin/sh -c 'for _ in $(seq 1 300); do [ -S {at}/link.sock ]"
        )) && worker.contains(&format!(
            "ExecStartPre=/bin/sh -c 'for _ in $(seq 1 300); do systemctl is-active --quiet {own}-storage.service && [ -S {at}/link.sock ]"
        )),
        "{storage}{worker}"
    );
    let written = [
        (format!("{own}-storage.service"), storage),
        (format!("{own}-worker.service"), worker),
    ];
    for (name, text) in &written {
        std::fs::write(units.join(name), text).expect("a unit");
    }
    let manager = |what: &str| sh(&format!("systemctl {what}"));
    let state = |unit: &str| {
        Command::new("systemctl")
            .args(["is-active", &format!("{own}-{unit}.service")])
            .output()
            .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
            .unwrap_or_default()
    };
    let restarts = || {
        manager(&format!("show -p NRestarts --value {own}-storage.service"))
            .trim()
            .parse::<u32>()
            .unwrap_or(0)
    };
    let until = |what: &dyn Fn() -> bool, most: Duration| {
        let start = Instant::now();
        while !what() && start.elapsed() < most {
            std::thread::sleep(Duration::from_millis(200));
        }
        what()
    };
    let outcome = std::panic::catch_unwind(|| {
        manager("daemon-reload");
        manager(&format!("start --no-block {own}-worker.service"));
        assert!(
            until(&|| restarts() >= 1, Duration::from_secs(90)),
            "the storage server failed and was started again"
        );
        assert_ne!(
            state("worker"),
            "active",
            "the worker waits for the storage server"
        );
        std::fs::write(&reachable, "").expect("the target answers");
        assert!(
            until(&|| state("storage") == "active", Duration::from_secs(90)),
            "the storage server is up once the target answers"
        );
        assert!(
            until(&|| state("worker") == "active", Duration::from_secs(60)),
            "the worker is up once the storage server is"
        );

        manager(&format!("stop {own}-storage.service"));
        std::thread::sleep(Duration::from_secs(2));
        assert_eq!(
            state("worker"),
            "active",
            "a worker goes on running when its storage server stops under it"
        );
        manager(&format!("start {own}-storage.service"));

        manager(&format!("stop {own}-worker.service"));
        manager(&format!("restart {own}-storage.service"));
        std::thread::sleep(Duration::from_secs(5));
        assert_eq!(state("storage"), "active");
        assert_eq!(
            state("worker"),
            "inactive",
            "a worker stopped on purpose stays stopped through a restart of its storage server"
        );

        let before = restarts();
        manager(&format!("kill --signal=KILL {own}-storage.service"));
        assert!(
            until(
                &|| restarts() > before && state("storage") == "active",
                Duration::from_secs(30)
            ),
            "systemd starts the storage server again after it died"
        );
        std::thread::sleep(Duration::from_secs(5));
        assert_eq!(
            state("worker"),
            "inactive",
            "a worker stopped on purpose stays stopped through systemd's own restart of its storage server"
        );

        std::fs::remove_file(&reachable).expect("the target goes away");
        manager(&format!("kill --signal=KILL {own}-storage.service"));
        assert!(
            std::path::Path::new(&format!("{at}/link.sock")).exists(),
            "a storage server killed hard leaves its sockets"
        );
        manager(&format!("start --no-block {own}-worker.service"));
        std::thread::sleep(Duration::from_secs(5));
        assert_ne!(
            state("worker"),
            "active",
            "the worker waits for a live storage server, not for the sockets a dead one left"
        );
        std::fs::write(&reachable, "").expect("the target answers again");
        assert!(
            until(&|| state("worker") == "active", Duration::from_secs(90)),
            "the worker is up once the storage server is live again"
        );
    });
    drop(
        Command::new("systemctl")
            .arg("stop")
            .args(written.iter().map(|(name, _)| name.as_str()))
            .output(),
    );
    drop(
        Command::new("systemctl")
            .arg("reset-failed")
            .args(written.iter().map(|(name, _)| name.as_str()))
            .output(),
    );
    for (name, _) in &written {
        drop(std::fs::remove_file(units.join(name)));
    }
    drop(Command::new("systemctl").arg("daemon-reload").output());
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn on_aarch64_the_worker_boots_the_guest_s_image_with_no_firmware() {
    let script = include_str!("../node/install-node.sh");
    let unit = include_str!("../node/systemd/virtax-worker.service");
    let x86 = script
        .lines()
        .find_map(|line| line.trim().strip_prefix("local x86_guest=\""))
        .and_then(|rest| rest.strip_suffix('"'))
        .expect("install-node.sh names x86_64's guest in the worker's unit");
    assert!(
        unit.contains(x86),
        "the worker's unit names the guest as install-node.sh rewrites it on aarch64"
    );
    let aarch64 = unit.replace(x86, "--kernel /usr/share/virtax/guest/Image");
    assert!(aarch64.contains("--kernel /usr/share/virtax/guest/Image "));
    assert!(!aarch64.contains("bzImage") && !aarch64.contains("--firmware"));
    let build = include_str!("../../release/build");
    assert!(
        build.contains(&format!("x86_guest=\"{x86}\""))
            && build.contains(
                "sed -i \"s#$x86_guest#--kernel /usr/share/virtax/guest/Image#\" \"$worker_unit\""
            ),
        "release/build makes aarch64's bundle carry the same unit"
    );
    assert!(
        script.contains("local aarch64_guest=\"--kernel /usr/share/virtax/guest/Image \"")
            && aarch64.contains("--kernel /usr/share/virtax/guest/Image "),
        "the installer takes the unit aarch64's bundle carries as it is"
    );
    assert!(
        script.contains("if [ \"$arch\" = x86_64 ]; then\n        ensure_amd_avic\n        ensure_intel_apicv\n    fi"),
        "AVIC and APICv are set up on x86_64 alone"
    );
}

const UNANSWERED_UNIT: &str = include_str!("../node/systemd/virtax-unanswered.service");
const WORKER_PROGRAM: &str = include_str!("../../worker/bin/src/main.rs");
const INGRESS_PROGRAM: &str = include_str!("../../ingress/bin/src/lib.rs");

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_host_loads_what_the_worker_and_the_ingress_node_kept_for_its_boot_before_its_network_is_up()
{
    let worker = "/var/lib/virtax/worker/unanswered.nft";
    let ingress = "/var/lib/virtax/ingress/unanswered.nft";
    assert!(
        WORKER_PROGRAM.contains(&format!("const UNANSWERED: &str = \"{worker}\";")),
        "the worker keeps it where the unit reads it"
    );
    assert!(
        INGRESS_PROGRAM.contains(&format!("pub const UNANSWERED: &str = \"{ingress}\";")),
        "the ingress node keeps its own where the unit reads it"
    );
    for line in [
        "DefaultDependencies=no".to_owned(),
        "After=local-fs.target systemd-modules-load.service".to_owned(),
        "Before=network-pre.target shutdown.target".to_owned(),
        "Wants=network-pre.target".to_owned(),
        format!("ConditionPathExists=|{worker}"),
        format!("ConditionPathExists=|{ingress}"),
        "Type=oneshot".to_owned(),
        "WantedBy=sysinit.target".to_owned(),
    ] {
        assert!(
            UNANSWERED_UNIT.lines().any(|seen| seen == line),
            "{line}: {UNANSWERED_UNIT}"
        );
    }
    assert!(
        !UNANSWERED_UNIT.contains("network-online"),
        "{UNANSWERED_UNIT}"
    );
    let script = UNANSWERED_UNIT
        .lines()
        .find_map(|line| line.strip_prefix("ExecStart=/bin/sh -c "))
        .expect("the unit runs nft for each table")
        .trim_matches('\'');
    let made = TempDir::new().expect("a directory");
    let at = |name: &str| made.path().join(name).display().to_string();
    let asked = at("asked");
    let nft = at("nft");
    std::fs::write(
        &nft,
        format!(
            "#!/bin/sh\necho \"$*\" >> {asked}\n[ \"$2\" != {} ]\n",
            at("worker")
        ),
    )
    .expect("an nft that refuses the worker's");
    sh(&format!("chmod 0755 {nft}"));
    let run = |tables: &[&str]| {
        for table in ["worker", "ingress", "asked"] {
            let _ = std::fs::remove_file(at(table));
        }
        for table in tables {
            std::fs::write(at(table), "").expect("a table");
        }
        let here = script
            .replace("/usr/sbin/nft", &nft)
            .replace(worker, &at("worker"))
            .replace(ingress, &at("ingress"));
        let status = Command::new("sh")
            .arg("-c")
            .arg(&here)
            .status()
            .expect("sh runs");
        (
            status.success(),
            std::fs::read_to_string(at("asked")).unwrap_or_default(),
        )
    };
    assert_eq!(
        run(&["ingress"]),
        (true, format!("-f {}\n", at("ingress"))),
        "an ingress node's host alone"
    );
    assert_eq!(
        run(&["worker", "ingress"]),
        (
            false,
            format!("-f {}\n-f {}\n", at("worker"), at("ingress"))
        ),
        "a host that is both: the one refused does not keep the other from loading"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_worker_s_host_and_an_ingress_node_s_are_given_the_unit_by_their_release_and_have_it_enabled() {
    let script = include_str!("../node/install-node.sh");
    assert!(script.contains(
        "install_unit \"$unpack/systemd/virtax-unanswered.service\" virtax-unanswered.service"
    ));
    assert!(script.contains("systemctl enable virtax-unanswered.service >/dev/null"));
    let marked = sh(&format!(
        "{}\nmark_restart virtax-unanswered.service && echo marked",
        crate::up::install_node_function("mark_restart").expect("mark_restart")
    ));
    assert_eq!(
        marked.trim(),
        "marked",
        "the unit is known and restarts nothing"
    );
    assert_eq!(
        script
            .matches("install_unit \"$unpack/systemd/virtax-unanswered.service\" virtax-unanswered.service")
            .count(),
        2,
        "the worker's role and the ingress node's"
    );
    assert_eq!(
        script
            .matches("systemctl enable virtax-unanswered.service >/dev/null")
            .count(),
        2
    );
}

/// Every value `key=` is given in a unit's `[Service]`.
fn service_says<'a>(unit: &'a str, key: &str) -> Vec<&'a str> {
    let service = unit
        .split_once("\n[Service]\n")
        .map_or("", |(_, rest)| rest.split("\n[").next().unwrap_or(""));
    service
        .lines()
        .filter_map(|line| line.strip_prefix(key)?.strip_prefix('='))
        .collect()
}

/// Every unit of a program of ours that stays running, and the oneshot that loads the boot's table, is ended by the
/// kernel only when nothing else is left: a machine's vmm, which the worker raises, goes first.
#[test]
fn every_program_of_ours_is_the_last_the_kernel_ends_when_a_host_runs_out_of_memory() {
    let units = [
        (
            "virtax-control",
            include_str!("../node/systemd/virtax-control.service"),
        ),
        (
            "virtax-console",
            include_str!("../node/systemd/virtax-console.service"),
        ),
        (
            "virtax-ingress",
            include_str!("../node/systemd/virtax-ingress.service"),
        ),
        ("virtax-storage", STORAGE_UNIT),
        ("virtax-worker", WORKER_UNIT),
        (
            "virtax-unanswered",
            include_str!("../node/systemd/virtax-unanswered.service"),
        ),
    ];
    for (name, unit) in units {
        assert_eq!(service_says(unit, "OOMScoreAdjust"), ["-900"], "{name}");
    }
    let script = include_str!("../node/install-node.sh");
    let start = script
        .find("\nendpoint_speaker_unit() {")
        .expect("the speaker's unit");
    let speaker = &script[start..start + script[start..].find("\n}\n").expect("its end")];
    assert_eq!(
        service_says(speaker, "OOMScoreAdjust"),
        ["-900"],
        "virtax-speaker"
    );
    let systemd = std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/node/systemd"))
        .expect("the units")
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".service"))
        .count();
    assert_eq!(
        systemd,
        units.len(),
        "a unit the installer writes is named here"
    );
}

/// What a program of ours makes on its host, and the directories systemd makes for it, are root's alone: every unit
/// of a program that stays running makes its files with no bit for anyone else, and its state and runtime
/// directories are entered by root alone, set so at each of its starts.
#[test]
fn what_each_program_of_ours_makes_on_its_host_is_root_s_alone() {
    let script = include_str!("../node/install-node.sh");
    let start = script
        .find("\nendpoint_speaker_unit() {")
        .expect("the speaker's unit");
    let speaker = &script[start..start + script[start..].find("\n}\n").expect("its end")];
    let units = [
        (
            "virtax-control",
            include_str!("../node/systemd/virtax-control.service"),
        ),
        (
            "virtax-console",
            include_str!("../node/systemd/virtax-console.service"),
        ),
        (
            "virtax-ingress",
            include_str!("../node/systemd/virtax-ingress.service"),
        ),
        ("virtax-storage", STORAGE_UNIT),
        ("virtax-worker", WORKER_UNIT),
        ("virtax-speaker", speaker),
    ];
    for (name, unit) in units {
        assert_eq!(service_says(unit, "UMask"), ["0077"], "{name}");
        for (directory, mode) in [
            ("StateDirectory", "StateDirectoryMode"),
            ("RuntimeDirectory", "RuntimeDirectoryMode"),
        ] {
            let modes = service_says(unit, mode);
            match service_says(unit, directory).is_empty() {
                true => assert!(modes.is_empty(), "{name}: {mode} without {directory}"),
                false => assert_eq!(modes, ["0700"], "{name}: {mode}"),
            }
        }
    }
    for (name, unit) in [
        (
            "virtax-control",
            include_str!("../node/systemd/virtax-control.service"),
        ),
        (
            "virtax-ingress",
            include_str!("../node/systemd/virtax-ingress.service"),
        ),
        ("virtax-storage", STORAGE_UNIT),
        ("virtax-worker", WORKER_UNIT),
    ] {
        assert!(
            !service_says(unit, "StateDirectory").is_empty(),
            "{name} keeps its state in a directory of its own"
        );
    }
}
