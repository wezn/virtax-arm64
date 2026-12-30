use super::*;
use crate::configuration::RangeConfig;

#[derive(serde::Deserialize)]
struct Ranges {
    ranges: Vec<RangeConfig>,
}

fn ranges() -> Vec<RangeConfig> {
    toml::from_str::<Ranges>(
        r#"
        ranges = [
            { name = "web", use = "hosts", blocks = ["109.94.97.83/32"] },
            { name = "public", use = "ports", blocks = ["109.94.97.83/32"], only = [{ from = 20000, to = 29999 }, { from = 61000, to = 65535 }] },
            { name = "edge", use = "ports", blocks = ["203.0.113.0/30"] },
        ]
        "#,
    )
    .unwrap()
    .ranges
}

#[test]
fn an_address_is_held_once_for_each_range_it_is_in() {
    let held = held(
        &ranges(),
        &[String::from("109.94.97.83"), String::from("203.0.113.1")],
    );
    let names: Vec<(&str, &str)> = held
        .iter()
        .map(|held| (held.range.as_str(), held.address.as_str()))
        .collect();
    assert_eq!(
        names,
        vec![
            ("edge", "203.0.113.1"),
            ("public", "109.94.97.83"),
            ("web", "109.94.97.83"),
        ]
    );
    assert_eq!(
        held[1].only,
        vec![
            virtax_machine::proto::PortRange {
                from: 20_000,
                to: 29_999
            },
            virtax_machine::proto::PortRange {
                from: 61_000,
                to: 65_535
            },
        ]
    );
    assert!(held[0].only.is_empty());
    assert!(held[2].only.is_empty());
}

#[test]
fn an_ipv6_address_is_held_in_the_range_whose_block_has_it_as_an_ipv4_one_is() {
    let ranges = toml::from_str::<Ranges>(
        r#"
        ranges = [
            { name = "web", use = "hosts", blocks = ["109.94.97.83/32", "2001:db8:7::/64"] },
            { name = "edge", use = "ports", blocks = ["2001:db8:9::1/128"] },
        ]
        "#,
    )
    .unwrap()
    .ranges;
    let held = held(
        &ranges,
        &[
            String::from("109.94.97.83"),
            String::from("2001:db8:7::5/64"),
            String::from("2001:db8:9::1"),
            String::from("2001:db8:8::1"),
        ],
    );
    let names: Vec<(&str, &str)> = held
        .iter()
        .map(|held| (held.range.as_str(), held.address.as_str()))
        .collect();
    assert_eq!(
        names,
        vec![
            ("edge", "2001:db8:9::1"),
            ("web", "109.94.97.83"),
            ("web", "2001:db8:7::5"),
        ]
    );
}
