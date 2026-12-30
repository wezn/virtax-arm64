use std::process::Command;

fn refused(arguments: &[&str], says: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_virtax-worker"))
        .args(arguments)
        .env("VIRTAX_LOG", "off")
        .output()
        .expect("the worker runs");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("error: "), "{stderr}");
    assert!(stderr.contains(says), "{stderr}");
}

#[test]
fn a_worker_that_cannot_read_its_configuration_says_why_on_standard_error() {
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("missing.toml");
    refused(&["--config", missing.to_str().unwrap()], "missing.toml");
    let broken = directory.path().join("broken.toml");
    std::fs::write(&broken, "[common\n").unwrap();
    refused(&["--config", broken.to_str().unwrap()], "line 1");
}

#[test]
fn a_storage_server_that_cannot_read_its_configuration_says_why_on_standard_error() {
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("pools.toml");
    refused(
        &["storage", "--config", missing.to_str().unwrap()],
        "pools.toml",
    );
}

#[test]
fn a_worker_with_invalid_telemetry_refuses_to_start_and_says_why() {
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join("node.toml");
    std::fs::write(
        &config,
        "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\nnode_key = \"node\"\n\n[own]\nname = \"w\"\nat = \"10.0.0.2\"\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_virtax-worker"))
        .args(["--config", config.to_str().unwrap()])
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", "ftp://collector")
        .output()
        .expect("the worker runs");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("telemetry endpoint"), "{stderr}");
}
