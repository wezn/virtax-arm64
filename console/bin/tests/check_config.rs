#![allow(clippy::unwrap_used)]

use std::process::{Command, Output};

const CONTROL: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\nnode_key = \"node\"\nkek = \"hunter2\"\n\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\n";

fn checked(text: &str) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("ctl-0.toml");
    std::fs::write(&file, text).unwrap();
    Command::new(env!("CARGO_BIN_EXE_virtax-console"))
        .args(["check-config", "--config", file.to_str().unwrap()])
        .env("VIRTAX_LOG", "off")
        .output()
        .expect("the console runs")
}

#[test]
fn check_config_says_ok_for_a_configuration_the_console_starts_with_and_why_not_for_one_it_cannot()
{
    let output = checked(CONTROL);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");

    let output = checked(&CONTROL.replace("kek = \"hunter2\"\n", ""));
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.starts_with("error: ") && said.contains("names no kek"),
        "{said}"
    );

    let output = checked(&CONTROL.replace("[own]\n", "[own]\nkek_soon = \"hunter2\"\n"));
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.contains("kek_soon") && said.contains("line"), "{said}");
    assert!(!said.contains("hunter2"), "{said}");
}
