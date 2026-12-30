use tempfile::TempDir;

use crate::render::render_all;
use crate::spec::ClusterSpec;
use crate::state::ClusterState;

/// A cluster of one worker and one ingress node, the worker's scratch and the
/// ingress node's edge card as given.
fn cluster(scratch: &str, edge: &str) -> String {
    format!(
        r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
outside = "eth0"
scratch = {scratch:?}

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["203.0.113.0/24"]

[[ingress]]
name = "ingress-0"
ssh = "ubuntu@10.0.0.3"
at = "10.0.0.3"
addresses = ["203.0.113.10"]
edge = [{edge:?}]
"#
    )
}

fn rendered(scratch: &str, edge: &str) -> anyhow::Result<crate::render::RenderedCluster> {
    let spec = ClusterSpec::parse(&cluster(scratch, edge))?;
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    render_all(&spec, &state)
}

#[test]
fn a_path_the_units_arguments_cannot_carry_is_refused_naming_its_key() {
    for (scratch, what) in [
        ("/mnt/my scratch", "a space"),
        ("/mnt/tab\tscratch", "a tab"),
        ("/mnt/\"scratch\"", "a double quote"),
        ("/mnt/scratch\\x", "a backslash"),
        ("/mnt/$HOME", "a dollar sign"),
        ("/mnt/line\nscratch", "a line's end"),
    ] {
        let Err(refused) = rendered(scratch, "eth1") else {
            panic!("{scratch:?}: a path the unit cannot carry is rendered");
        };
        let refused = format!("{refused:#}");
        assert!(
            refused.contains("worker 'worker-0''s scratch")
                && refused.contains(what)
                && refused.contains("which its unit's arguments cannot carry"),
            "{scratch:?}: {refused}"
        );
    }
}

#[test]
fn an_edge_card_the_units_arguments_cannot_carry_is_refused_naming_its_key() {
    let Err(refused) = rendered("/mnt/scratch", "eth 1") else {
        panic!("a card the unit cannot carry is rendered");
    };
    let refused = format!("{refused:#}");
    assert!(
        refused.contains("ingress 'ingress-0''s edge card") && refused.contains("a space"),
        "{refused}"
    );
}

#[test]
fn what_the_units_arguments_carry_renders_as_before() {
    let Ok(rendered) = rendered("/mnt/nvme-1/scratch_dir.v2", "eth1") else {
        panic!("a plain path and card are refused");
    };
    assert!(
        rendered.workers[0]
            .worker_env
            .contains("--scratch /mnt/nvme-1/scratch_dir.v2"),
        "{}",
        rendered.workers[0].worker_env
    );
    assert!(
        rendered.ingress[0].ingress_env.contains("--edge eth1"),
        "{}",
        rendered.ingress[0].ingress_env
    );
}

#[test]
fn a_control_node_s_at_the_console_s_environment_cannot_carry_is_refused() {
    for (at, what) in [
        ("ctl$0.example", "a dollar sign"),
        ("ctl\"0.example", "a double quote"),
        ("ctl\\0.example", "a backslash"),
    ] {
        let text = cluster("/mnt/scratch", "eth1").replace(
            "name = \"ctl-0\"\nssh = \"ubuntu@10.0.0.1\"\nat = \"10.0.0.1\"",
            &format!(
                "name = \"ctl-0\"\nssh = \"ubuntu@10.0.0.1\"\nat = {at:?}\nlisten = \"10.0.0.1\""
            ),
        );
        assert!(
            text.contains(&format!("at = {at:?}")),
            "the file names the at"
        );
        let refused = match ClusterSpec::parse(&text) {
            Ok(_) => panic!("{at:?}: an at the console's environment cannot carry is taken"),
            Err(refused) => format!("{refused:#}"),
        };
        assert!(
            refused.contains("control 'ctl-0''s at") && refused.contains(what),
            "{at:?}: {refused}"
        );
    }
}
