use std::process::Command;

use tempfile::TempDir;
use virtax_cluster::proto::{
    Health, Ingress, Learner, Member, Membership, Placement, Worker, learner,
};

use crate::control_api::{DrainFor, arriving_said, check_can_drain_worker};
use crate::render::render_all;
use crate::spec::ClusterSpec;
use crate::state::ClusterState;
use crate::up::{
    Holding, ReconcilePlan, StillHeld, control_probe_script, disks_held_by, ingress_probe_script,
    leave_once_it_holds_nothing, parse_probe_output, plan_reconcile, sha256_hex,
    worker_probe_script,
};

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");
const WORKER_UNIT: &str = include_str!("../node/systemd/virtax-worker.service");

fn worker_member(
    name: &str,
    membership: Membership,
    placement: Placement,
    health: Health,
) -> Member {
    Member {
        node: Some(Learner {
            kind: Some(learner::Kind::Worker(Worker {
                name: name.to_owned(),
                at: "10.0.0.1".to_owned(),
            })),
        }),
        membership: membership as i32,
        placement: Some(placement as i32),
        health: health as i32,
        ..Default::default()
    }
}

fn ingress_member(name: &str) -> Member {
    Member {
        node: Some(Learner {
            kind: Some(learner::Kind::Ingress(Ingress {
                name: name.to_owned(),
                at: "10.0.0.20".to_owned(),
            })),
        }),
        membership: Membership::Serving as i32,
        placement: None,
        health: Health::Alive as i32,
        ..Default::default()
    }
}

fn sample_spec() -> ClusterSpec {
    let toml = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
outside = "eth0"
stretches = ["storage-1:0..512GiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[worker]]
name = "worker-2"
ssh = "ubuntu@10.0.0.4"
at = "10.0.0.4"
outside = "eth0"
stretches = ["storage-1:512GiB..1TiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-2"
host_id = "00000000-0000-4000-8000-000000000002"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["203.0.113.0/24"]

[[ingress]]
name = "ingress-0"
ssh = "ubuntu@10.0.0.20"
at = "10.0.0.20"
addresses = ["203.0.113.10"]

[[ingress]]
name = "ingress-2"
ssh = "ubuntu@10.0.0.22"
at = "10.0.0.22"
addresses = ["203.0.113.12"]
"#;
    ClusterSpec::parse(toml).expect("valid sample spec")
}

#[test]
fn plan_reconcile_classifies_added_existing_and_removed_workers_and_ingress() {
    let spec = sample_spec();
    let members = vec![
        worker_member(
            "worker-0",
            Membership::Serving,
            Placement::Included,
            Health::Alive,
        ),
        worker_member(
            "worker-1",
            Membership::Serving,
            Placement::Included,
            Health::Alive,
        ),
        ingress_member("ingress-0"),
        ingress_member("ingress-1"),
    ];

    let plan = plan_reconcile(&spec, &members);
    assert_eq!(
        plan,
        ReconcilePlan {
            workers_to_add: vec!["worker-2".to_owned()],
            workers_existing: vec!["worker-0".to_owned()],
            workers_to_remove: vec!["worker-1".to_owned()],
            ingress_to_add: vec!["ingress-2".to_owned()],
            ingress_existing: vec!["ingress-0".to_owned()],
            ingress_to_remove: vec!["ingress-1".to_owned()],
        }
    );
}

#[test]
fn plan_reconcile_on_fresh_cluster_marks_all_nodes_to_add() {
    let spec = sample_spec();
    let plan = plan_reconcile(&spec, &[]);
    assert_eq!(plan.workers_to_add, vec!["worker-0", "worker-2"]);
    assert!(plan.workers_existing.is_empty());
    assert!(plan.workers_to_remove.is_empty());
    assert_eq!(plan.ingress_to_add, vec!["ingress-0", "ingress-2"]);
    assert!(plan.ingress_existing.is_empty());
    assert!(plan.ingress_to_remove.is_empty());
}

#[test]
fn check_can_drain_allows_empty_worker_even_when_sole_or_dead() {
    let solo = vec![worker_member(
        "worker-0",
        Membership::Serving,
        Placement::Included,
        Health::Alive,
    )];
    check_can_drain_worker("worker-0", DrainFor::Update, &solo, &[])
        .expect("empty solo worker can drain");

    let dead = vec![worker_member(
        "worker-0",
        Membership::Serving,
        Placement::Included,
        Health::Dead,
    )];
    check_can_drain_worker("worker-0", DrainFor::Update, &dead, &[])
        .expect("empty dead worker can drain");
}

#[test]
fn check_can_drain_refuses_busy_worker_without_other_available_worker() {
    let machines = vec!["mch_1".to_owned(), "mch_2".to_owned()];

    let solo = vec![worker_member(
        "worker-0",
        Membership::Serving,
        Placement::Included,
        Health::Alive,
    )];
    let err = check_can_drain_worker("worker-0", DrainFor::Update, &solo, &machines)
        .expect_err("solo busy worker cannot drain");
    let said = err.to_string();
    assert!(
        said.starts_with(
            "worker 'worker-0' cannot be updated: it has 2 machine(s) on it (mch_1, mch_2)"
        ) && said.contains("its drain could never finish")
            && said.contains("Stop or hibernate those machines first")
            && said.contains("add a worker to cluster.toml"),
        "{said}"
    );

    let err = check_can_drain_worker("worker-0", DrainFor::Removal, &solo, &machines)
        .expect_err("solo busy worker cannot be removed");
    let said = err.to_string();
    assert!(
        said.starts_with("worker 'worker-0' cannot be removed: it has 2 machine(s) on it")
            && said.contains("Stop or hibernate those machines first")
            && said.contains("keep the worker in cluster.toml"),
        "{said}"
    );

    // Other worker is excluded, draining, or dead -> still cannot receive VMs.
    for other in [
        worker_member(
            "worker-1",
            Membership::Serving,
            Placement::Excluded,
            Health::Alive,
        ),
        worker_member(
            "worker-1",
            Membership::Draining,
            Placement::Included,
            Health::Alive,
        ),
        worker_member(
            "worker-1",
            Membership::Serving,
            Placement::Included,
            Health::Dead,
        ),
    ] {
        let members = vec![
            worker_member(
                "worker-0",
                Membership::Serving,
                Placement::Included,
                Health::Alive,
            ),
            other,
        ];
        assert!(check_can_drain_worker("worker-0", DrainFor::Update, &members, &machines).is_err());
    }
}

#[test]
fn check_can_drain_refuses_dead_worker_with_machines_even_when_peer_exists() {
    let members = vec![
        worker_member(
            "worker-0",
            Membership::Serving,
            Placement::Included,
            Health::Dead,
        ),
        worker_member(
            "worker-1",
            Membership::Serving,
            Placement::Included,
            Health::Alive,
        ),
    ];
    let err = check_can_drain_worker(
        "worker-0",
        DrainFor::Update,
        &members,
        &["mch_1".to_owned()],
    )
    .expect_err("dead busy worker cannot drain");
    assert!(
        err.to_string().contains("dead worker 'worker-0'"),
        "{err:#}"
    );
}

#[test]
fn check_can_drain_allows_busy_worker_when_healthy_peer_exists() {
    let members = vec![
        worker_member(
            "worker-0",
            Membership::Serving,
            Placement::Included,
            Health::Alive,
        ),
        worker_member(
            "worker-1",
            Membership::Serving,
            Placement::Included,
            Health::Alive,
        ),
    ];
    check_can_drain_worker(
        "worker-0",
        DrainFor::Update,
        &members,
        &["mch_1".to_owned()],
    )
    .expect("busy worker can drain to healthy peer");
}

#[test]
fn probe_output_distinguishes_up_to_date_start_only_and_drain_needed() {
    let clean = parse_probe_output("");
    assert!(clean.is_up_to_date());
    assert!(!clean.needs_drain());

    let start_only = parse_probe_output("start:virtax-worker.service inactive\n");
    assert!(!start_only.is_up_to_date());
    assert!(!start_only.needs_drain());
    assert_eq!(start_only.summary(), "virtax-worker.service inactive");

    let needs_drain = parse_probe_output(
        "drain:server release 0.1.0 -> 0.2.0\ndrain:worker.toml changed\nstart:virtax-worker.service inactive\n",
    );
    assert!(!needs_drain.is_up_to_date());
    assert!(needs_drain.needs_drain());
    assert_eq!(
        needs_drain.summary(),
        "server release 0.1.0 -> 0.2.0, worker.toml changed, virtax-worker.service inactive"
    );
}

#[test]
fn probe_scripts_use_sha256_digests_without_leaking_config_contents() {
    let spec = sample_spec();
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render");

    let worker_script = worker_probe_script("0.2.0", &rendered.workers[0]);
    assert!(worker_script.contains(&sha256_hex(&rendered.workers[0].worker_toml)));
    assert!(worker_script.contains(&sha256_hex(&rendered.workers[0].storage_toml)));
    assert!(worker_script.contains(&sha256_hex(&rendered.workers[0].worker_env)));
    assert!(worker_script.contains("virtax_host"));
    assert!(!worker_script.contains(&state.kek));
    assert!(!worker_script.contains(&state.node_key));

    let control_script = control_probe_script("0.2.0", &rendered.controls[0]);
    assert!(control_script.contains(&sha256_hex(&rendered.controls[0].control_toml)));
    assert!(!control_script.contains(&state.kek));

    let ingress_script = ingress_probe_script("0.2.0", &rendered.ingress[0]);
    assert!(ingress_script.contains(&sha256_hex(&rendered.ingress[0].ingress_toml)));
    assert!(!ingress_script.contains(&state.node_key));
}

#[test]
fn each_probe_judges_its_services_by_the_program_its_run_judges_them_by() {
    let spec = sample_spec();
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render");
    let checked = |script: String| {
        script
            .lines()
            .filter_map(|line| line.strip_prefix("check_service "))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        checked(control_probe_script("0.2.0", &rendered.controls[0])),
        [
            "virtax-control.service /usr/local/bin/virtax-control",
            "virtax-console.service /usr/local/bin/virtax-console"
        ]
    );
    let worker = checked(worker_probe_script("0.2.0", &rendered.workers[0]));
    assert_eq!(
        worker[..2],
        [
            "virtax-storage.service /usr/local/bin/virtax-worker",
            "virtax-worker.service /usr/local/bin/virtax-worker"
        ],
        "the storage server is the worker's program"
    );
    assert!(
        worker[2..]
            .iter()
            .all(|line| line == "virtax-speaker.service /usr/local/bin/virtax-worker"),
        "the speaker is the worker's program: {worker:?}"
    );
    assert_eq!(
        checked(ingress_probe_script("0.2.0", &rendered.ingress[0])),
        ["virtax-ingress.service /usr/local/bin/virtax-ingress"]
    );
}

/// Runs the service-convergence tail of `install-node.sh` with a stub `systemctl` to verify
/// that unchanged services are never restarted and worker/storage restarts occur cleanly.
fn run_service_convergence(
    role: &str,
    active_units: &[&str],
    restart_flags: &[&str],
    daemon_reload: bool,
) -> (bool, Vec<String>) {
    run_service_convergence_with_vmm(
        role,
        active_units,
        restart_flags,
        daemon_reload,
        false,
        false,
    )
}

fn run_service_convergence_with_vmm(
    role: &str,
    active_units: &[&str],
    restart_flags: &[&str],
    daemon_reload: bool,
    drained: bool,
    vmm_changed: bool,
) -> (bool, Vec<String>) {
    run_service_convergence_holding(
        role,
        active_units,
        restart_flags,
        daemon_reload,
        drained,
        vmm_changed,
        NOTHING_HELD,
    )
}

/// What `worker_holds` says of a worker that holds nothing of any machine.
const NOTHING_HELD: &str = "held\t\nregions\t0\ntaps\t\n";

/// install-node.sh's function `name`, as its text.
fn install_node_function(name: &str) -> &'static str {
    let start = INSTALL_NODE
        .find(&format!("{name}() {{"))
        .unwrap_or_else(|| panic!("install-node.sh has {name}"));
    let end = start
        + INSTALL_NODE[start..]
            .find("\n}\n")
            .unwrap_or_else(|| panic!("{name} ends"))
        + 3;
    &INSTALL_NODE[start..end]
}

fn run_service_convergence_holding(
    role: &str,
    active_units: &[&str],
    restart_flags: &[&str],
    daemon_reload: bool,
    drained: bool,
    vmm_changed: bool,
    holds: &str,
) -> (bool, Vec<String>) {
    let (ok, calls) = run_service_convergence_at(
        role,
        active_units,
        restart_flags,
        daemon_reload,
        drained,
        vmm_changed,
        holds,
        &Speaker::NONE,
    );
    (ok, said_apart(calls))
}

/// `calls` without what the script said between them.
fn said_apart(calls: Vec<String>) -> Vec<String> {
    calls
        .into_iter()
        .filter(|call| !call.starts_with("said: "))
        .collect()
}

/// A worker's speaker, as the tail of install-node.sh finds it.
struct Speaker<'a> {
    /// Where the endpoint's settings are (`$endpoint_root`): a worker with a
    /// speaker when given.
    endpoint: Option<&'a std::path::Path>,
    /// Whether this run wrote the speaker's unit on a host that had none.
    unit_new: bool,
    /// The units whose start and restart fail.
    failing: &'a [&'a str],
}

impl Speaker<'_> {
    const NONE: Speaker<'static> = Speaker {
        endpoint: None,
        unit_new: false,
        failing: &[],
    };
}

/// As [`run_service_convergence_holding`], with the worker's speaker as
/// `speaker` says.
#[allow(clippy::too_many_arguments)]
fn run_service_convergence_at(
    role: &str,
    active_units: &[&str],
    restart_flags: &[&str],
    daemon_reload: bool,
    drained: bool,
    vmm_changed: bool,
    holds: &str,
    speaker: &Speaker<'_>,
) -> (bool, Vec<String>) {
    let mark_start = INSTALL_NODE
        .find("mark_restart() {")
        .expect("install-node.sh has mark_restart");
    let mark_end = mark_start
        + INSTALL_NODE[mark_start..]
            .find("\n}\n")
            .expect("mark_restart ends")
        + 3;
    let tail_start = INSTALL_NODE
        .find("if [ \"$daemon_reload\" -eq 1 ]; then")
        .expect("install-node.sh has daemon_reload check");

    let dir = TempDir::new().expect("temp dir");
    let bin = dir.path().join("bin");
    let log = dir.path().join("systemctl.log");
    std::fs::create_dir_all(&bin).expect("bin dir");

    let active_case = if active_units.is_empty() {
        String::from("exit 3")
    } else {
        format!(
            "case \"$3\" in {}) exit 0 ;; *) exit 3 ;; esac",
            active_units.join("|")
        )
    };
    let failing_case = if speaker.failing.is_empty() {
        String::new()
    } else {
        format!(
            "case \"$2\" in {}) case \"$1\" in start|restart) exit 1 ;; esac ;; esac\n",
            speaker.failing.join("|")
        )
    };
    crate::stubs::executable(
        &bin.join("systemctl"),
        &format!(
            "#!/bin/sh\nif [ \"$1\" = \"is-active\" ]; then\n    {active_case}\nfi\necho \"$*\" >> {}\n{failing_case}exit 0\n",
            log.display()
        ),
    );

    let mut restart_invocations = String::new();
    for flag in restart_flags {
        restart_invocations.push_str(&format!("mark_restart '{flag}'\n"));
    }

    let script = format!(
        "set -euo pipefail\nrole='{role}'\ndrained={}\nvmm_changed={}\nrestart_control=0\nrestart_console=0\nrestart_storage=0\nrestart_worker=0\nrestart_ingress=0\nrestart_speaker=0\nendpoint_root='{}'\nspeaker_unit_new={}\ndaemon_reload={}\nprograms_down=0\nsay() {{ echo \"said: $*\" >> {}; }}\nworker_holds() {{ printf '{}'; }}\nkeep_to_root() {{ :; }}\n{}\n{}\n{}\n{}\n{}",
        usize::from(drained),
        usize::from(vmm_changed),
        speaker
            .endpoint
            .map(|endpoint| endpoint.display().to_string())
            .unwrap_or_default(),
        usize::from(speaker.unit_new),
        usize::from(daemon_reload),
        log.display(),
        holds,
        install_node_function("holds_nothing"),
        install_node_function("end_spare_vmms"),
        &INSTALL_NODE[mark_start..mark_end],
        restart_invocations,
        &INSTALL_NODE[tail_start..],
    );

    let output = Command::new("bash")
        .arg("-c")
        .arg(script)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("bash runs");

    let calls = std::fs::read_to_string(&log)
        .unwrap_or_default()
        .lines()
        .filter(|call| !call.starts_with("show "))
        .map(str::to_owned)
        .collect();
    (output.status.success(), calls)
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_does_not_restart_active_unchanged_worker_services() {
    let (ok, calls) = run_service_convergence(
        "worker",
        &["virtax-storage.service", "virtax-worker.service"],
        &[],
        false,
    );
    assert!(ok);
    assert!(
        !calls
            .iter()
            .any(|c| c.starts_with("restart ") || c.starts_with("stop ") || c == "daemon-reload"),
        "unexpected disruptive systemctl calls: {calls:?}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_restarts_only_worker_when_storage_is_unchanged() {
    let (ok, calls) = run_service_convergence(
        "worker",
        &["virtax-storage.service", "virtax-worker.service"],
        &["virtax-worker.service"],
        false,
    );
    assert!(ok);
    assert!(calls.iter().any(|c| c == "restart virtax-worker.service"));
    assert!(
        !calls
            .iter()
            .any(|c| c == "restart virtax-storage.service" || c == "stop virtax-storage.service"),
        "storage should not be restarted: {calls:?}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_stops_worker_before_restarting_storage_without_double_restart() {
    let (ok, calls) = run_service_convergence(
        "worker",
        &["virtax-storage.service", "virtax-worker.service"],
        &["virtax-storage.service"],
        true,
    );
    assert!(ok);
    let ops: Vec<&str> = calls
        .iter()
        .filter(|c| !c.starts_with("enable "))
        .map(String::as_str)
        .collect();
    assert_eq!(
        ops,
        vec![
            "daemon-reload",
            "stop virtax-worker.service",
            "restart virtax-storage.service",
            "start virtax-worker.service",
        ]
    );
}

/// A worker with an endpoint, its speaker's settings in a directory of its own.
fn with_endpoint(
    active_units: &[&str],
    restart_flags: &[&str],
    drained: bool,
    vmm_changed: bool,
) -> Vec<String> {
    said_apart(with_endpoint_saying(
        active_units,
        restart_flags,
        drained,
        vmm_changed,
        false,
        &[],
    ))
}

/// As [`with_endpoint`], the speaker's unit new on the host when `unit_new`,
/// the `failing` units' starts failing, with what the script said between
/// the calls ("said: …").
fn with_endpoint_saying(
    active_units: &[&str],
    restart_flags: &[&str],
    drained: bool,
    vmm_changed: bool,
    unit_new: bool,
    failing: &[&str],
) -> Vec<String> {
    let root = TempDir::new().expect("temp dir");
    std::fs::create_dir_all(root.path().join("etc/virtax")).expect("etc/virtax");
    std::fs::write(
        root.path().join("etc/virtax/endpoint.env"),
        "VIRTAX_ENDPOINT=10.255.0.1\n",
    )
    .expect("endpoint.env");
    let (ok, calls) = run_service_convergence_at(
        "worker",
        active_units,
        restart_flags,
        false,
        drained,
        vmm_changed,
        NOTHING_HELD,
        &Speaker {
            endpoint: Some(root.path()),
            unit_new,
            failing,
        },
    );
    assert!(ok);
    calls
        .into_iter()
        .filter(|call| !call.starts_with("enable "))
        .collect()
}

/// The speaker of a worker with an endpoint is started before the worker
/// wherever the installer starts the worker itself, so that a speaker of a
/// new build carries what the host's learned map held over before the
/// worker's programs read it; a restart of the worker restarts its speaker
/// (PartOf, Before) and is not followed by another restart of it.
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_starts_the_speaker_before_the_worker() {
    // The storage server changed: the worker is stopped, its speaker with it.
    assert_eq!(
        with_endpoint(
            &["virtax-storage.service", "virtax-worker.service"],
            &["virtax-storage.service"],
            false,
            false
        ),
        [
            "stop virtax-worker.service",
            "restart virtax-storage.service",
            "start virtax-speaker.service",
            "start virtax-worker.service"
        ]
    );
    // Spare vmms refreshed on a drained worker.
    assert_eq!(
        with_endpoint(
            &["virtax-storage.service", "virtax-worker.service"],
            &[],
            true,
            true
        ),
        [
            "stop virtax-worker.service",
            "kill --kill-who=all --signal=SIGTERM virtax-worker.service",
            "start virtax-speaker.service",
            "start virtax-worker.service"
        ]
    );
    // The worker's program changed: one restart, which restarts its speaker first.
    assert_eq!(
        with_endpoint(
            &[
                "virtax-storage.service",
                "virtax-worker.service",
                "virtax-speaker.service"
            ],
            &["virtax-worker.service"],
            false,
            false
        ),
        ["restart virtax-worker.service"]
    );
    // A first install: nothing runs yet.
    assert_eq!(
        with_endpoint(&[], &[], false, false),
        [
            "start virtax-storage.service",
            "start virtax-speaker.service",
            "start virtax-worker.service"
        ]
    );
    // Only the speaker's unit changed.
    assert_eq!(
        with_endpoint(
            &[
                "virtax-storage.service",
                "virtax-worker.service",
                "virtax-speaker.service"
            ],
            &["virtax-speaker.service"],
            false,
            false
        ),
        ["restart virtax-speaker.service"]
    );
}

/// A worker that failed beside a speaker of the build before that still runs
/// (a failure of the worker is not passed on to its speaker): wherever the
/// installer starts the worker itself and the worker's program changed, the
/// speaker is restarted first, so that the new speaker runs beside the new
/// worker.
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_failed_worker_beside_a_running_speaker_gets_the_new_speaker_first() {
    let beside = ["virtax-storage.service", "virtax-speaker.service"];
    assert_eq!(
        with_endpoint(&beside, &["virtax-worker.service"], false, false),
        [
            "restart virtax-speaker.service",
            "start virtax-worker.service"
        ],
        "the worker not active"
    );
    assert_eq!(
        with_endpoint(&beside, &["virtax-storage.service"], false, false),
        [
            "restart virtax-storage.service",
            "restart virtax-speaker.service",
            "start virtax-worker.service"
        ],
        "the storage server changed"
    );
    assert_eq!(
        with_endpoint(&beside, &["virtax-worker.service"], true, true),
        [
            "kill --kill-who=all --signal=SIGTERM virtax-worker.service",
            "restart virtax-speaker.service",
            "start virtax-worker.service"
        ],
        "spare vmms refreshed on a drained worker"
    );
    assert_eq!(
        with_endpoint(&beside, &[], false, false),
        ["start virtax-worker.service"],
        "nothing changed: the speaker that runs is left"
    );
}

/// A speaker whose unit was there before this run and is down when the
/// worker's program changed has a learned map to carry over: the worker is
/// stopped, the speaker started, and the worker started, as where the storage
/// server changed. One whose unit this run wrote (a build before had none) is
/// started after the worker's restart.
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_speaker_that_is_down_starts_before_the_changed_worker() {
    let up = ["virtax-storage.service", "virtax-worker.service"];
    assert_eq!(
        with_endpoint(&up, &["virtax-worker.service"], false, false),
        [
            "stop virtax-worker.service",
            "start virtax-speaker.service",
            "start virtax-worker.service"
        ]
    );
    assert_eq!(
        said_apart(with_endpoint_saying(
            &up,
            &["virtax-worker.service", "virtax-speaker.service"],
            false,
            false,
            true,
            &[]
        )),
        [
            "restart virtax-worker.service",
            "start virtax-speaker.service"
        ],
        "its unit new here"
    );
}

/// A speaker that does not start does not keep the worker down: it is said,
/// and the worker starts without it.
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_speaker_that_does_not_start_leaves_the_worker_to_start_without_it() {
    let failing = ["virtax-speaker.service"];
    let calls = with_endpoint_saying(
        &["virtax-storage.service"],
        &[],
        false,
        false,
        false,
        &failing,
    );
    let at = |wanted: &dyn Fn(&str) -> bool| {
        calls
            .iter()
            .position(|call| wanted(call))
            .unwrap_or_else(|| panic!("{calls:?}"))
    };
    let start = at(&|call| call == "start virtax-speaker.service");
    let said = at(&|call| {
        call.starts_with("said: virtax-speaker.service did not start")
            && call.ends_with("the worker starts without it")
    });
    let worker = at(&|call| call == "start virtax-worker.service");
    assert!(start < said && said < worker, "{calls:?}");
    let calls = with_endpoint_saying(
        &["virtax-storage.service", "virtax-speaker.service"],
        &["virtax-storage.service"],
        false,
        false,
        false,
        &failing,
    );
    assert_eq!(
        said_apart(calls.clone()),
        [
            "restart virtax-storage.service",
            "restart virtax-speaker.service",
            "start virtax-worker.service"
        ]
    );
    assert!(
        calls
            .iter()
            .any(|call| call.starts_with("said: virtax-speaker.service did not start again")),
        "{calls:?}"
    );
    let calls = with_endpoint_saying(
        &["virtax-storage.service", "virtax-worker.service"],
        &["virtax-worker.service"],
        false,
        false,
        false,
        &failing,
    );
    assert_eq!(
        said_apart(calls),
        [
            "stop virtax-worker.service",
            "start virtax-speaker.service",
            "start virtax-worker.service"
        ],
        "a speaker down before the changed worker"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_starts_inactive_services_on_fresh_install() {
    let (ok, calls) = run_service_convergence("worker", &[], &["virtax-storage.service"], true);
    assert!(ok);
    let ops: Vec<&str> = calls
        .iter()
        .filter(|c| !c.starts_with("enable "))
        .map(String::as_str)
        .collect();
    assert_eq!(
        ops,
        vec![
            "daemon-reload",
            "start virtax-storage.service",
            "start virtax-worker.service",
        ]
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_does_not_restart_active_unchanged_control_or_ingress_services() {
    let (ok, calls) = run_service_convergence(
        "control",
        &["virtax-control.service", "virtax-console.service"],
        &[],
        false,
    );
    assert!(ok);
    assert!(
        !calls.iter().any(|c| c.starts_with("restart ")),
        "{calls:?}"
    );

    let (ok, calls) = run_service_convergence("ingress", &["virtax-ingress.service"], &[], false);
    assert!(ok);
    assert!(
        !calls.iter().any(|c| c.starts_with("restart ")),
        "{calls:?}"
    );
}

#[test]
fn worker_systemd_unit_preserves_running_vmms_across_worker_restarts() {
    assert!(
        WORKER_UNIT
            .lines()
            .any(|line| line.trim() == "KillMode=process"),
        "virtax-worker.service must set KillMode=process"
    );
    assert!(
        WORKER_UNIT
            .lines()
            .any(|line| line.trim() == "RuntimeDirectoryPreserve=yes"),
        "virtax-worker.service must preserve /run/virtax/vmm sockets"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_refreshes_spare_vmms_only_when_drained_and_vmm_changed() {
    // Undrained worker with vmm_changed=1 must NEVER kill VMMs.
    let (ok, calls) = run_service_convergence_with_vmm(
        "worker",
        &["virtax-storage.service", "virtax-worker.service"],
        &["virtax-worker.service"],
        false,
        false,
        true,
    );
    assert!(ok);
    assert!(
        !calls.iter().any(|c| c.starts_with("kill ")),
        "undrained worker must not kill VMMs: {calls:?}"
    );

    // Drained worker with vmm_changed=1 stops worker, signals idle spare VMMs, then starts worker.
    let (ok, calls) = run_service_convergence_with_vmm(
        "worker",
        &["virtax-storage.service", "virtax-worker.service"],
        &["virtax-storage.service"],
        false,
        true,
        true,
    );
    assert!(ok);
    let ops: Vec<&str> = calls
        .iter()
        .filter(|c| !c.starts_with("enable "))
        .map(String::as_str)
        .collect();
    assert_eq!(
        ops,
        vec![
            "stop virtax-worker.service",
            "kill --kill-who=all --signal=SIGTERM virtax-worker.service",
            "restart virtax-storage.service",
            "start virtax-worker.service",
        ]
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_ends_no_vmm_of_a_drained_worker_that_still_holds_a_machine() {
    let (ok, calls) = run_service_convergence_holding(
        "worker",
        &["virtax-storage.service", "virtax-worker.service"],
        &["virtax-storage.service"],
        false,
        true,
        true,
        "held\tmch_a\nregions\t1\ntaps\tvirtax-xa\n",
    );
    assert!(ok);
    assert!(
        !calls.iter().any(|c| c.starts_with("kill ")),
        "a vmm of a machine the worker holds must never be signalled: {calls:?}"
    );
}

/// What install-node.sh's `worker_holds` says on this host, with the worker
/// unit's command line as `argv`, the host module's device at `device` and the
/// files in `dir`.
fn worker_holds_here(dir: &std::path::Path, argv: &str, device: &str) -> String {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).expect("bin dir");
    crate::stubs::executable(
        &bin.join("systemctl"),
        &format!("#!/bin/sh\n[ \"$1\" = show ] && echo '{argv}'\nexit 0\n"),
    );
    let script = crate::up::worker_holds_script()
        .expect("install-node.sh's worker_holds")
        .replace("/dev/virtax-control", device);
    let output = Command::new("bash")
        .arg("-c")
        .arg(script)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("bash runs");
    assert!(output.status.success(), "worker_holds runs: {output:?}");
    String::from_utf8(output.stdout).expect("worker_holds says text")
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_installer_reads_a_drained_worker_holding_a_machine_still_as_not_drained() {
    let dir = TempDir::new().expect("temp dir");
    let held = dir.path().join("held.json");
    let argv = format!(
        "{{ path=/usr/local/bin/virtax-worker ; argv[]=/usr/local/bin/virtax-worker --held {} --taps vxt-none- --network ; }}",
        held.display()
    );
    let device = dir.path().join("no-module").display().to_string();

    std::fs::write(&held, r#"{"mch_a":{"volumes":["v"]}}"#).expect("held.json");
    let holds = crate::up::WorkerHolds::parse(&worker_holds_here(dir.path(), &argv, &device))
        .expect("what the worker holds");
    assert_eq!(holds.machines, "mch_a");
    assert!(
        !holds.is_nothing(),
        "a machine held still is something: {holds:?}"
    );
    assert!(holds.summary().contains("mch_a"), "{}", holds.summary());

    std::fs::write(&held, "{}").expect("held.json");
    let holds = crate::up::WorkerHolds::parse(&worker_holds_here(dir.path(), &argv, &device))
        .expect("what the worker holds");
    assert!(
        holds.is_nothing(),
        "no machine, no region, no tap: {holds:?}"
    );

    std::fs::remove_file(&held).expect("no held.json");
    let holds = crate::up::WorkerHolds::parse(&worker_holds_here(dir.path(), &argv, &device))
        .expect("what the worker holds");
    assert!(
        holds.is_nothing(),
        "a worker without held.json holds no machine: {holds:?}"
    );

    std::fs::write(&held, "not json").expect("held.json");
    let holds = crate::up::WorkerHolds::parse(&worker_holds_here(dir.path(), &argv, &device))
        .expect("what the worker holds");
    assert_eq!(holds.machines, "?");
    assert!(
        !holds.is_nothing(),
        "what cannot be read is never nothing: {holds:?}"
    );

    std::fs::write(&held, "{}").expect("held.json");
    let with_taps = argv.replace("vxt-none-", "lo");
    let holds = crate::up::WorkerHolds::parse(&worker_holds_here(dir.path(), &with_taps, &device))
        .expect("what the worker holds");
    assert_eq!(holds.taps, "lo");
    assert!(
        !holds.is_nothing(),
        "a tap of a machine is something: {holds:?}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn install_node_refuses_a_drained_worker_that_still_holds_a_machine_before_changing_it() {
    let start = INSTALL_NODE
        .find("# A drained worker that still holds anything")
        .expect("install-node.sh refuses a worker that still holds something");
    let end = start
        + INSTALL_NODE[start..]
            .find("\nfi\n")
            .expect("the refusal ends")
        + 4;
    let refusal = &INSTALL_NODE[start..end];
    let run = |holds: &str| {
        Command::new("bash")
            .arg("-c")
            .arg(format!(
                "set -euo pipefail\nrole=worker\ndrained=1\nworker_holds() {{ printf '{holds}'; }}\n{}\n{refusal}\necho CHANGED\n",
                install_node_function("holds_nothing")
            ))
            .output()
            .expect("bash runs")
    };
    let refused = run("held\\tmch_a\\nregions\\t2\\ntaps\\tvirtax-xa\\n");
    assert!(!refused.status.success(), "{refused:?}");
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(
        said.contains("mch_a") && said.contains("nothing on it is changed"),
        "{said}"
    );
    assert!(!String::from_utf8_lossy(&refused.stdout).contains("CHANGED"));

    let went_on = run(NOTHING_HELD);
    assert!(went_on.status.success(), "{went_on:?}");
    assert!(String::from_utf8_lossy(&went_on.stdout).contains("CHANGED"));
}

#[test]
fn what_a_worker_holds_is_read_only_when_it_says_all_three() {
    assert!(crate::up::WorkerHolds::parse("held\t\nregions\t0\n").is_err());
    let unreadable = crate::up::WorkerHolds::parse("held\t\nregions\t?\ntaps\t\n").expect("parsed");
    assert!(
        !unreadable.is_nothing(),
        "regions that cannot be read are never nothing"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_host_without_a_worker_unit_is_never_read_as_holding_nothing() {
    let dir = TempDir::new().expect("temp dir");
    let device = dir.path().join("no-module").display().to_string();
    let holds = crate::up::WorkerHolds::parse(&worker_holds_here(dir.path(), "", &device))
        .expect("what the worker holds");
    assert_eq!((holds.machines.as_str(), holds.taps.as_str()), ("?", "?"));
    assert!(
        !holds.is_nothing(),
        "no unit to say where held.json and the taps are: {holds:?}"
    );
}

/// Runs install-node.sh's `module_swap_refused` for the module of the
/// release's source, with the module loaded or not, the loaded one of that
/// source (`kept`) or not, and `module_holds` answering `holds`.
fn swap_refused(loaded: bool, kept: bool, holds: &str) -> (bool, String) {
    let dir = TempDir::new().expect("temp dir");
    let modules = dir.path().join("modules");
    std::fs::write(
        &modules,
        if loaded {
            "virtax_host 1 0 - Live 0x0\n"
        } else {
            "kvm 1 0 - Live 0x0\n"
        },
    )
    .expect("the loaded modules");
    let function = format!(
        "{}\n{}",
        install_node_function("module_swap_holds"),
        install_node_function("module_swap_refused")
    )
    .replace("/proc/modules", &modules.display().to_string());
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\nmodule_holds() {{ echo '{holds}'; }}\nmodule_kept_for_source() {{ {}; }}\n{function}\nif module_swap_refused 5ce5; then echo REFUSED; else echo SWAPS; fi\n",
            if kept { "return 0" } else { "return 1" }
        ))
        .output()
        .expect("bash runs");
    assert!(output.status.success(), "{output:?}");
    (
        String::from_utf8_lossy(&output.stdout).contains("REFUSED"),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_host_module_is_replaced_only_when_the_loaded_one_holds_nothing_unloading_destroys() {
    assert!(
        !swap_refused(true, true, "3 2 1").0,
        "a loaded module of the release's source stays loaded: no swap"
    );
    assert!(
        !swap_refused(false, false, "?").0,
        "nothing loaded, nothing to destroy"
    );
    assert!(
        !swap_refused(true, false, "0 0 0").0,
        "a loaded module that holds nothing"
    );
    let (refused, said) = swap_refused(true, false, "0 1 0");
    assert!(refused, "a memory layer only the module may have");
    assert!(
        said.contains("0 1 0") && said.contains("nothing on the worker is changed"),
        "{said}"
    );
    assert!(swap_refused(true, false, "2 0 0").0, "put-away pages");
    assert!(swap_refused(true, false, "0 0 1").0, "a region");
    assert!(
        swap_refused(true, false, "?").0,
        "a module that cannot say is never swapped"
    );
}

#[test]
fn install_node_decides_on_the_module_swap_before_it_installs_anything_of_the_worker() {
    let start = INSTALL_NODE
        .find("install_server_bundle() {")
        .expect("install-node.sh has install_server_bundle");
    let bundle = &INSTALL_NODE[start..];
    let refused = bundle
        .find("module_swap_waited \"$holds_wait\"")
        .expect("the bundle asks whether the module may be swapped");
    let first_worker_binary = bundle
        .find("install_binary \"$unpack/bin/virtax-worker\"")
        .expect("the bundle installs the worker");
    assert!(
        refused < first_worker_binary,
        "the module swap is refused before any of the worker is installed"
    );
}

#[test]
fn install_node_swaps_the_host_module_before_it_installs_any_program_of_the_worker() {
    let start = INSTALL_NODE
        .find("install_server_bundle() {")
        .expect("install-node.sh has install_server_bundle");
    let bundle = &INSTALL_NODE[start..];
    let swap = bundle
        .find("install_package_module \"$package\"")
        .expect("the bundle swaps the module");
    let first_worker_binary = bundle
        .find("install_binary \"$unpack/bin/virtax-worker\"")
        .expect("the bundle installs the worker");
    assert!(swap < first_worker_binary, "the module is swapped first");
}

/// What install-node.sh's `module_holds` says with the module loaded or not,
/// and its control device at `device`.
fn module_holds_here(loaded: bool, device: &std::path::Path) -> String {
    let dir = TempDir::new().expect("temp dir");
    let modules = dir.path().join("modules");
    std::fs::write(
        &modules,
        if loaded {
            "virtax_host 1 0 - Live 0x0\n"
        } else {
            "kvm 1 0 - Live 0x0\n"
        },
    )
    .expect("loaded modules");
    let function = install_node_function("module_holds")
        .replace("/proc/modules", &modules.display().to_string())
        .replace("/dev/virtax-control", &device.display().to_string());
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!("set -euo pipefail\n{function}\nmodule_holds\n"))
        .output()
        .expect("bash runs");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_loaded_host_module_without_its_device_cannot_say_what_it_holds() {
    let dir = TempDir::new().expect("temp dir");
    let missing = dir.path().join("virtax-control");
    assert_eq!(
        module_holds_here(false, &missing),
        "0 0 0",
        "nothing loaded holds nothing"
    );
    assert_eq!(
        module_holds_here(true, &missing),
        "?",
        "loaded, and no device to ask"
    );
}

#[test]
fn install_node_starts_the_workers_programs_before_it_lets_the_swap_go() {
    let service = INSTALL_NODE
        .rfind("case \"$role\" in\ncontrol)\n    ensure_service")
        .expect("install-node.sh has its service section");
    let tail = &INSTALL_NODE[service..];
    let started = tail
        .find("systemctl start virtax-worker.service")
        .expect("the service section starts the worker");
    let let_go = tail
        .find("programs_down=0")
        .expect("the service section lets the programs go");
    assert!(started < let_go, "the programs are started before");
}

/// The worker a kvm reload is tried on.
#[derive(Clone, Copy)]
struct KvmWorker {
    drained: bool,
    running: bool,
}

/// What a kvm reload did: whether the run succeeded, the calls the
/// stand-ins saw, what it said, and the module's file in /etc/modprobe.d.
struct KvmReloaded {
    ok: bool,
    calls: Vec<String>,
    said: String,
    next_boot: String,
}

/// Runs install-node.sh's `ensure_amd_avic` or `ensure_intel_apicv` (by
/// `function`) on a host whose kvm module `module` has `param` off and whose
/// CPU can have it, on `worker`, then `then`.
fn kvm_reload(
    function: &str,
    module: &str,
    param: &str,
    cpu: &str,
    worker: KvmWorker,
    then: &str,
) -> KvmReloaded {
    let dir = TempDir::new().expect("temp dir");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin dir");
    let calls = dir.path().join("calls");
    let log = calls.display().to_string();
    let modules = dir.path().join("modules");
    std::fs::write(&modules, format!("{module} 1 0 - Live 0x0\n")).expect("loaded modules");
    let parameters = dir.path().join("parameters");
    std::fs::create_dir_all(&parameters).expect("parameters dir");
    std::fs::write(parameters.join(param), "N\n").expect("the parameter");
    let cpuinfo = dir.path().join("cpuinfo");
    std::fs::write(&cpuinfo, format!("flags\t\t: fpu {cpu}\n")).expect("cpuinfo");
    for (name, body) in [
        (
            "systemctl",
            format!(
                "echo \"systemctl $*\" >> {log}\nif [ \"$1\" = is-active ]; then exit {}; fi\n",
                if worker.running { 0 } else { 3 }
            ),
        ),
        ("rmmod", format!("echo \"rmmod $*\" >> {log}\n")),
        (
            "modprobe",
            format!(
                "echo \"modprobe $*\" >> {log}\necho Y > {}\n",
                parameters.join(param).display()
            ),
        ),
    ] {
        crate::stubs::executable(&bin.join(name), &format!("#!/bin/sh\n{body}"));
    }
    let reload = install_node_function(function)
        .replace("/sbin/", "")
        .replace("/proc/modules", &modules.display().to_string())
        .replace("/proc/cpuinfo", &cpuinfo.display().to_string())
        .replace(
            &format!("/sys/module/{module}/parameters"),
            &parameters.display().to_string(),
        )
        .replace(
            "/etc/modprobe.d",
            &dir.path().join("modprobe.d").display().to_string(),
        );
    let script = format!(
        "set -euo pipefail\nscratch='{}'\ndrained={}\nrestart_worker=0\ndaemon_reload=0\nswap_armed=0\nswap_dest=''\nswap_before=''\nswap_new_loaded=0\nprograms_down=0\nsay() {{ echo \"$*\" >&2; }}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\ntrap swap_put_back EXIT\n{reload}\n{function}\n{then}\n",
        dir.path().display(),
        u8::from(worker.drained),
        install_node_function("put_whole"),
        install_node_function("put_text"),
        install_node_function("is_module_param_enabled"),
        install_node_function("kvm_reload_waits"),
        install_node_function("worker_program_files"),
        install_node_function("put_back_worker_programs"),
        install_node_function("swap_put_back")
            .replace("/proc/modules", &modules.display().to_string()),
    );
    let output = Command::new("bash")
        .arg("-c")
        .arg(script)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("bash runs");
    let seen = std::fs::read_to_string(&calls)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    let next_boot = std::fs::read_dir(dir.path().join("modprobe.d"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| std::fs::read_to_string(entry.path()).unwrap_or_default())
        .collect();
    KvmReloaded {
        ok: output.status.success(),
        calls: seen,
        said: String::from_utf8_lossy(&output.stderr).into_owned(),
        next_boot,
    }
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_failure_after_the_worker_is_stopped_to_reload_kvm_starts_it_again() {
    for (function, module, param, cpu) in [
        ("ensure_amd_avic", "kvm_amd", "avic", "avic"),
        ("ensure_intel_apicv", "kvm_intel", "enable_apicv", "apicv"),
    ] {
        let drained = KvmWorker {
            drained: true,
            running: true,
        };
        let KvmReloaded {
            ok, calls, said, ..
        } = kvm_reload(function, module, param, cpu, drained, "false");
        assert!(!ok, "{function}: the run stops");
        assert_eq!(
            calls,
            vec![
                "systemctl is-active --quiet virtax-worker.service".to_owned(),
                "systemctl stop virtax-worker.service".to_owned(),
                format!("rmmod {module}"),
                format!("modprobe {module}"),
                "systemctl start virtax-storage.service virtax-worker.service".to_owned(),
            ],
            "{function}: the worker stopped to reload kvm is started again"
        );
        assert!(
            said.contains("the run stopped with the worker's programs stopped: the worker's programs are started again"),
            "{function}: {said}"
        );
        let KvmReloaded { ok, calls, .. } =
            kvm_reload(function, module, param, cpu, drained, "programs_down=0");
        assert!(ok, "{function}: {calls:?}");
        assert!(
            !calls.iter().any(|call| call.starts_with("systemctl start")),
            "{function}: a run that goes on leaves the start to the service section: {calls:?}"
        );
    }
}

/// A run on a worker that is not drained, its program running, as `up` runs
/// one that only lacks a running program: kvm's setting is written for the
/// next boot, said, and nothing is stopped or loaded again; the speaker, part
/// of the worker's unit, is left as it is with it.
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_worker_not_drained_gets_kvms_setting_for_the_next_boot_and_nothing_is_stopped() {
    for (function, module, param, cpu, wanted) in [
        (
            "ensure_amd_avic",
            "kvm_amd",
            "avic",
            "avic",
            "options kvm_amd avic=1\n",
        ),
        (
            "ensure_intel_apicv",
            "kvm_intel",
            "enable_apicv",
            "apicv",
            "options kvm_intel enable_apicv=1\n",
        ),
    ] {
        let serving = KvmWorker {
            drained: false,
            running: true,
        };
        let reloaded = kvm_reload(function, module, param, cpu, serving, "true");
        assert!(reloaded.ok, "{function}: {}", reloaded.said);
        assert_eq!(
            reloaded.calls,
            vec!["systemctl is-active --quiet virtax-worker.service".to_owned()],
            "{function}: nothing is stopped, unloaded or loaded"
        );
        assert_eq!(
            reloaded.next_boot, wanted,
            "{function}: the next boot's line"
        );
        let said: Vec<&str> = reloaded.said.lines().collect();
        assert_eq!(said.len(), 1, "{function}: one line: {said:?}");
        assert!(
            said[0].starts_with(&format!("{module} has "))
                && said[0].contains("loaded again with it at this worker's next drained run or reboot; nothing that runs is stopped for it"),
            "{function}: {said:?}"
        );

        // A worker whose program does not run, as a new one is, has nothing
        // to stop: kvm is loaded again there now.
        let new = KvmWorker {
            drained: false,
            running: false,
        };
        let reloaded = kvm_reload(function, module, param, cpu, new, "true");
        assert!(reloaded.ok, "{function}: {}", reloaded.said);
        assert_eq!(
            reloaded.calls,
            vec![
                "systemctl is-active --quiet virtax-worker.service".to_owned(),
                "systemctl is-active --quiet virtax-worker.service".to_owned(),
                format!("rmmod {module}"),
                format!("modprobe {module}"),
            ],
            "{function}: loaded again without a stop"
        );
    }
}

/// Runs install-node.sh's `module_swap_waited` for `seconds`, with the module
/// loaded or not and `module_holds` answering `holds` in turn (the last one
/// from then on); answers whether the swap may go on, and what it said.
fn swap_waited(loaded: bool, holds: &[&str], seconds: u64) -> (bool, String, String) {
    swap_waited_from(loaded, "5ce5", holds, seconds)
}

/// As `swap_waited`, with the source the loaded module names (none for a
/// module an earlier release installed built ahead of time).
fn swap_waited_from(
    loaded: bool,
    source: &str,
    holds: &[&str],
    seconds: u64,
) -> (bool, String, String) {
    let dir = TempDir::new().expect("temp dir");
    let modules = dir.path().join("modules");
    std::fs::write(
        &modules,
        if loaded {
            "virtax_host 1 0 - Live 0x0\n"
        } else {
            "kvm 1 0 - Live 0x0\n"
        },
    )
    .expect("the loaded modules");
    let answers = dir.path().join("answers");
    std::fs::write(&answers, holds.join("\n") + "\n").expect("what module_holds says");
    let functions = format!(
        "{}\n{}\n{}",
        install_node_function("module_swap_holds"),
        install_node_function("module_swap_why"),
        install_node_function("module_swap_waited")
    )
    .replace("/proc/modules", &modules.display().to_string())
    .replace("sleep 2", "sleep 0.05");
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\nsay() {{ echo \"$*\"; }}\nmodule_kept_for_source() {{ return 1; }}\nloaded_module_source() {{ echo '{source}'; }}\nmodule_holds() {{ if [ \"$(wc -l < {answers})\" -gt 1 ]; then head -n 1 {answers}; sed -i 1d {answers}; else cat {answers}; fi; }}\n{functions}\nif module_swap_waited {seconds} 5ce5; then echo SWAPS; else echo REFUSED; fi\n",
            answers = answers.display()
        ))
        .output()
        .expect("bash runs");
    assert!(output.status.success(), "{output:?}");
    let said = String::from_utf8_lossy(&output.stdout).into_owned();
    (
        said.contains("SWAPS"),
        said,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_module_built_ahead_of_time_that_still_holds_something_is_refused_with_why_it_is_replaced() {
    let (swaps, said, refused) = swap_waited_from(true, "", &["2 0 0"], 0);
    assert!(!swaps, "{said}");
    assert!(
        refused.contains("did not drain within 0s: the loaded host module names no source: an earlier release installed it built ahead of time, and the release's package's module replaces it whatever its source, for which the worker must be drained; the host module would be replaced"),
        "{refused}"
    );
    let (_, _, refused) = swap_waited(true, &["2 0 0"], 0);
    assert!(!refused.contains("names no source"), "{refused}");
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_drained_worker_s_host_module_is_waited_for_until_it_holds_nothing() {
    let (swaps, said, _) = swap_waited(true, &["0 1 0", "0 1 0", "0 0 0"], 30);
    assert!(swaps, "{said}");
    assert!(
        said.contains("still holds put-away pages, memory layers, regions: 0 1 0"),
        "it says what is held while it waits: {said}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_host_module_that_still_holds_something_when_the_wait_ends_is_not_drained() {
    let (swaps, said, refused) = swap_waited(true, &["2 0 0"], 0);
    assert!(!swaps, "{said}");
    assert!(
        refused.contains("did not drain within 0s")
            && refused.contains("2 0 0")
            && refused.contains("nothing on the worker is changed, and it stays draining"),
        "{refused}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_new_worker_with_no_host_module_loaded_waits_for_nothing() {
    let (swaps, said, _) = swap_waited(false, &["?"], 0);
    assert!(swaps, "{said}");
}

#[test]
fn a_drained_worker_is_given_what_is_left_of_the_drain_timeout_to_wait_for_its_host_module() {
    let start = INSTALL_NODE
        .find("install_server_bundle() {")
        .expect("install-node.sh has install_server_bundle");
    let bundle = &INSTALL_NODE[start..];
    let waited = bundle
        .find("module_swap_waited \"$holds_wait\"")
        .expect("the bundle waits for the module");
    let first_worker_binary = bundle
        .find("install_binary \"$unpack/bin/virtax-worker\"")
        .expect("the bundle installs the worker");
    assert!(
        waited < first_worker_binary,
        "the wait comes before anything of the worker is changed"
    );
    let up = include_str!("up.rs");
    assert!(
        up.contains("--drained --holds-wait {}"),
        "a drained worker is told how long it may wait"
    );
}

#[test]
fn a_worker_that_kept_its_table_for_the_boot_without_the_unit_enabled_is_converged_without_a_drain()
{
    let spec = sample_spec();
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render");
    let script = worker_probe_script("0.2.0", &rendered.workers[0]);
    assert!(script.lines().any(|line| line
        == "[ ! -e /var/lib/virtax/worker/unanswered.nft ] || systemctl is-enabled --quiet virtax-unanswered.service 2>/dev/null || echo 'start:virtax-unanswered.service not enabled'"));
    let probe = parse_probe_output("start:virtax-unanswered.service not enabled\n");
    assert!(!probe.is_up_to_date());
    assert!(!probe.needs_drain());
}

#[test]
fn an_ingress_node_that_kept_its_table_for_the_boot_without_the_unit_enabled_is_converged() {
    let spec = sample_spec();
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render");
    let script = ingress_probe_script("0.2.0", &rendered.ingress[0]);
    assert!(script.lines().any(|line| line
        == "[ ! -e /var/lib/virtax/ingress/unanswered.nft ] || systemctl is-enabled --quiet virtax-unanswered.service 2>/dev/null || echo 'start:virtax-unanswered.service not enabled'"));
}

const LAYERS_SAID: &str = "DISK\tdisk-a\nOPEN\t-\nHELD\tworker-1\nLAYER\tIS\tWHOLE\tSEGMENTS\nl0\tfrozen\tyes\t3\nl1\tlive\t-\t0\n\nDISK\tdisk-b\nOPEN\tworker-0\nHELD\tworker-0\nLAYER\tIS\tWHOLE\tSEGMENTS\nl2\tlive\t-\t0\n\nDISK\tdisk-c\nOPEN\tworker-1\nHELD\t-\nLAYER\tIS\tWHOLE\tSEGMENTS\n";

#[test]
fn the_disks_a_worker_holds_are_those_it_has_open_or_still_holds() {
    let held = |name| disks_held_by(LAYERS_SAID, name).expect("layers' own words are read");
    assert_eq!(held("worker-1"), ["disk-a", "disk-c"]);
    assert_eq!(held("worker-0"), ["disk-b"]);
    assert!(held("worker-2").is_empty());
    assert!(
        disks_held_by("", "worker-1")
            .expect("no words is no disk")
            .is_empty()
    );
}

const NOT_WHOLE_SAID: &str = "DISK\tLAYER\tOPEN\tHELD\ndisk-a\tl0\t-\tworker-1\n";

#[test]
fn words_that_are_not_layers_own_are_never_read_as_holding_nothing() {
    for (said, why) in [
        (NOT_WHOLE_SAID, "line 1"),
        ("error: no such command\n", "line 1"),
        ("DISK\tdisk-a\nHELD\tworker-1\n", "not the OPEN line"),
        ("DISK\tdisk-a\nOPEN\t-\nHELD\t-\n", "ends in the middle"),
        (
            "DISK\tdisk-a\nOPEN\t-\nHELD\t-\nLAYER\tIS\tWHOLE\tSEGMENTS\nl1\tlive\tyes\t0\n",
            "not a layer's line",
        ),
        (
            "DISK\tdisk-a\nOPEN\t-\nHELD\t-\nLAYER\tIS\tWHOLE\tSEGMENTS\n\n",
            "ends in the middle",
        ),
    ] {
        let refused = format!(
            "{:#}",
            disks_held_by(said, "worker-2").expect_err("an answer that cannot be read is refused")
        );
        assert!(refused.contains(why), "{said:?}: {refused}");
        assert!(refused.contains(said.trim_end()), "{refused}");
    }
}

async fn left_on(said: &'static str) -> (anyhow::Result<bool>, bool) {
    let left = std::cell::Cell::new(false);
    let answered = leave_once_it_holds_nothing(
        "worker-1",
        std::time::Instant::now() + std::time::Duration::from_secs(600),
        std::time::Duration::from_secs(600),
        holding_now(),
        || async {
            Ok(StillHeld {
                disks: disks_held_by(said, "worker-1")?,
                arriving: Vec::new(),
            })
        },
        || async {
            left.set(true);
            Ok(true)
        },
    )
    .await;
    (answered, left.get())
}

#[tokio::test]
async fn a_garbled_answer_stops_the_run_before_the_worker_leaves() {
    let (answered, left) = left_on("DISK\tdisk-a\nOPEN\t-\nsomething else\n").await;
    answered.expect_err("a garbled answer stops the run");
    assert!(!left);
}

#[tokio::test]
async fn the_not_whole_table_stops_the_run_before_the_worker_leaves() {
    let (answered, left) = left_on(NOT_WHOLE_SAID).await;
    answered.expect_err("the --not-whole table is not layers' answer");
    assert!(!left);
}

fn holding_now() -> Holding {
    Holding {
        apart: std::time::Duration::ZERO,
        poll: std::time::Duration::from_millis(1),
    }
}

#[tokio::test]
async fn a_removed_worker_that_still_holds_a_disk_is_not_left() {
    let left = std::cell::Cell::new(false);
    let said = leave_once_it_holds_nothing(
        "worker-1",
        std::time::Instant::now(),
        std::time::Duration::from_secs(600),
        holding_now(),
        || async {
            Ok(StillHeld {
                disks: disks_held_by(LAYERS_SAID, "worker-1")?,
                arriving: Vec::new(),
            })
        },
        || async {
            left.set(true);
            Ok(true)
        },
    )
    .await
    .expect_err("a worker that holds a disk is not made to leave");
    assert!(!left.get());
    let said = format!("{said:#}");
    assert!(
        said.contains("it still holds the disks disk-a, disk-c; it was not made to leave"),
        "{said}"
    );
}

#[tokio::test]
async fn a_removed_worker_leaves_once_it_holds_nothing_seen_twice() {
    let looks = std::cell::Cell::new(0);
    let left = std::cell::Cell::new(false);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    let answered = leave_once_it_holds_nothing(
        "worker-1",
        deadline,
        std::time::Duration::from_secs(600),
        holding_now(),
        || {
            looks.set(looks.get() + 1);
            let held = match looks.get() {
                1 => disks_held_by(LAYERS_SAID, "worker-1").map(|disks| StillHeld {
                    disks,
                    arriving: Vec::new(),
                }),
                2 => Ok(StillHeld {
                    disks: Vec::new(),
                    arriving: vec![String::from("m-1")],
                }),
                _ => Ok(StillHeld::default()),
            };
            async move { held }
        },
        || async {
            left.set(true);
            Ok(true)
        },
    )
    .await
    .expect("a worker that holds nothing leaves");
    assert!(answered && left.get());
    assert_eq!(
        looks.get(),
        4,
        "a disk held, then a machine arriving, then nothing seen twice"
    );
}

fn placed(id: &str, on: &str, arriving_from: Option<&str>) -> virtax_cluster::proto::Placed {
    virtax_cluster::proto::Placed {
        id: id.to_owned(),
        on: Some(on.to_owned()),
        arriving: arriving_from.map(|from| virtax_cluster::proto::Arriving {
            from: from.to_owned(),
        }),
        ..Default::default()
    }
}

#[test]
fn the_machines_arriving_from_a_worker_are_those_whose_arriving_names_it_wherever_they_are_on() {
    let machines = [
        placed("m-3", "worker-0", Some("worker-1")),
        placed("m-1", "worker-2", Some("worker-1")),
        placed("m-2", "worker-1", None),
        placed("m-4", "worker-1", Some("worker-0")),
    ];
    assert_eq!(
        arriving_said(5, "worker-1", &machines).expect("the oldest the release applies says it"),
        ["m-1", "m-3"]
    );
    assert!(
        arriving_said(13, "worker-2", &machines)
            .expect("newer rules say it")
            .is_empty()
    );
}

#[test]
fn a_cluster_older_than_the_fifth_rules_is_never_read_as_none_arriving() {
    for rules in [0, 1, 4] {
        let refused = format!(
            "{:#}",
            arriving_said(rules, "worker-1", &[placed("m-1", "worker-1", None)])
                .expect_err("no arriving is recorded under older rules")
        );
        assert!(
            refused.contains(&format!("agreed rules {rules}, older than the fifth rules"))
                && refused.contains("the run stops before it leaves"),
            "{refused}"
        );
    }
}

#[tokio::test]
async fn a_removed_worker_a_machine_still_arrives_from_is_not_left() {
    let left = std::cell::Cell::new(false);
    let machines = [placed("m-1", "worker-0", Some("worker-1"))];
    let said = leave_once_it_holds_nothing(
        "worker-1",
        std::time::Instant::now(),
        std::time::Duration::from_secs(600),
        holding_now(),
        || async {
            Ok(StillHeld {
                disks: disks_held_by("", "worker-1")?,
                arriving: arriving_said(13, "worker-1", &machines)?,
            })
        },
        || async {
            left.set(true);
            Ok(true)
        },
    )
    .await
    .expect_err("a worker a machine still arrives from is not made to leave");
    assert!(!left.get());
    let said = format!("{said:#}");
    assert!(
        said.contains("it still holds the machines m-1, still arriving where they moved from it; it was not made to leave"),
        "{said}"
    );
}

#[tokio::test]
async fn a_cluster_older_than_the_fifth_rules_stops_the_run_before_the_worker_leaves() {
    let left = std::cell::Cell::new(false);
    leave_once_it_holds_nothing(
        "worker-1",
        std::time::Instant::now() + std::time::Duration::from_secs(600),
        std::time::Duration::from_secs(600),
        holding_now(),
        || async {
            Ok(StillHeld {
                disks: disks_held_by("", "worker-1")?,
                arriving: arriving_said(1, "worker-1", &[])?,
            })
        },
        || async {
            left.set(true);
            Ok(true)
        },
    )
    .await
    .expect_err("an answer that cannot say what arrives stops the run");
    assert!(!left.get());
}
