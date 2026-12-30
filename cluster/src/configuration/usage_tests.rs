use super::{Configuration, UsageReports};

const BASE: &str =
    "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\nnode_key = \"node\"\n";
const OWN: &str = "\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\n";

fn loaded(common: &str, own: &str) -> Result<Configuration, String> {
    let file = tempfile::NamedTempFile::new().expect("a file");
    std::fs::write(file.path(), format!("{BASE}{common}\n{OWN}{own}\n")).expect("written");
    Configuration::load(file.path()).map_err(|error| format!("{error:#}"))
}

#[test]
fn usage_reports_are_sent_unless_the_configuration_says_false() {
    let said = |common| loaded(common, "").map(|loaded| loaded.common.usage_reports);
    assert_eq!(said(""), Ok(UsageReports::Sent));
    assert_eq!(said("usage_reports = true"), Ok(UsageReports::Sent));
    assert_eq!(said("usage_reports = false"), Ok(UsageReports::TurnedOff));
    assert!(said("usage_reports = \"no\"").is_err());
}

#[test]
fn a_node_may_name_another_receiver_for_its_reports() {
    let to = |own| loaded("", own).map(|loaded| loaded.own.report_to.map(String::from));
    assert_eq!(to(""), Ok(None));
    assert_eq!(
        to("report_to = \"http://127.0.0.1:9000\""),
        Ok(Some(String::from("http://127.0.0.1:9000/")))
    );
    assert!(to("report_to = \"not a url\"").is_err());
}

#[test]
fn a_node_may_wait_another_time_between_its_reports() {
    let every = |own| loaded("", own).map(|loaded| loaded.own.report_every);
    assert_eq!(every(""), Ok(None));
    assert_eq!(every("report_every = 2"), Ok(Some(super::Seconds(2))));
    assert!(every("report_every = \"soon\"").is_err());
}
