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
fn a_ports_range_that_says_nothing_caps_segments_at_1360() {
    let common =
        common(r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30"] }"#).unwrap();
    assert_eq!(common.ranges[0].largest_segment, DEFAULT_LARGEST_SEGMENT);
    assert_eq!(DEFAULT_LARGEST_SEGMENT, 1360);
}

#[test]
fn each_block_of_a_ports_range_carries_its_ranges_cap_and_hosts_carry_none() {
    let common = common(
        r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30", "198.51.100.7/32"], largest_segment = 1200 },
           { name = "web", use = "hosts", blocks = ["192.0.2.9/32"] },
           { name = "other", use = "ports", blocks = ["192.0.2.0/24"] },"#,
    )
    .unwrap();
    let caps: Vec<(&str, u16)> = common
        .largest_segments()
        .map(|(block, bytes)| (block.as_str(), bytes))
        .collect();
    assert_eq!(
        caps,
        [
            ("203.0.113.0/30", 1200),
            ("198.51.100.7/32", 1200),
            ("192.0.2.0/24", 1360)
        ]
    );
}

#[test]
fn a_hosts_range_cannot_cap_segments() {
    let refused = common(
        r#"{ name = "web", use = "hosts", blocks = ["203.0.113.9/32"], largest_segment = 1300 }"#,
    )
    .unwrap_err();
    assert!(
        refused
            .message()
            .contains("largest_segment is only for a range for ports"),
        "{refused}"
    );
}

#[test]
fn a_cap_below_what_every_ipv4_host_takes_is_refused() {
    let refused = common(
        r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30"], largest_segment = 535 }"#,
    )
    .unwrap_err();
    assert!(refused.message().contains("below 536"), "{refused}");
    assert!(
        common(r#"{ name = "public", use = "ports", blocks = ["203.0.113.0/30"], largest_segment = 536 }"#)
            .is_ok()
    );
}
