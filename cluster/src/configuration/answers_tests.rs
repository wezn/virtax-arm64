use super::*;

fn common(ranges: &str) -> Result<Common, toml::de::Error> {
    toml::from_str(&format!(
        r#"
        controls = [{{ name = "ctl-0", at = "10.0.0.1" }}]
node_key = "node"
        ranges = [{ranges}]
        "#
    ))
}

#[test]
fn a_range_that_says_nothing_sends_its_answers_back_through_the_ingress_node() {
    let common =
        common(r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30"] }"#).unwrap();
    assert_eq!(common.ranges[0].answers, AnswersLeave::ThroughIngress);
    assert_eq!(common.answered_from_worker().count(), 0);
}

#[test]
fn a_ports_range_may_have_its_answers_leave_from_the_worker() {
    let common = common(
        r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30", "198.51.100.7/32"], answers = "from-worker" },
           { name = "other", use = "ports", blocks = ["192.0.2.0/24"], answers = "through-ingress" },"#,
    )
    .unwrap();
    assert_eq!(common.ranges[0].answers, AnswersLeave::FromWorker);
    assert_eq!(common.ranges[1].answers, AnswersLeave::ThroughIngress);
    let blocks: Vec<&str> = common
        .answered_from_worker()
        .map(AddressBlock::as_str)
        .collect();
    assert_eq!(blocks, ["203.0.113.0/30", "198.51.100.7/32"]);
}

#[test]
fn a_hosts_range_cannot_say_how_its_answers_leave() {
    let refused = common(
        r#"{ name = "web", use = "hosts", blocks = ["203.0.113.9/32"], answers = "from-worker" }"#,
    )
    .unwrap_err();
    assert!(
        refused
            .message()
            .contains("answers is only for a range for ports"),
        "{refused}"
    );
}

#[test]
fn an_unknown_way_for_answers_is_refused() {
    assert!(
        common(r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30"], answers = "sideways" }"#)
            .is_err()
    );
}
