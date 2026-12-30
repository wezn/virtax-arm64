use super::*;

fn configuration(ranges: &str, own: &str) -> Result<Configuration, toml::de::Error> {
    toml::from_str(&format!(
        r#"
        [common]
        controls = [{{ name = "ctl-0", at = "10.0.0.1" }}]
node_key = "node"
        ranges = [{ranges}]

        [own]
        name = "ctl-0"
        at = "10.0.0.1"
        {own}
        "#
    ))
}

const HOSTS: &str = r#"{ name = "web", use = "hosts", blocks = ["109.94.97.83/32"] },"#;
const STAGING: &str = r#"{ name = "public", use = "ports", blocks = ["109.94.97.83/32"], only = [{ from = 20000, to = 29999 }, { from = 61000, to = 65535 }] },"#;
const UNBOUNDED: &str = r#"{ name = "public", use = "ports", blocks = ["109.94.97.0/24"] },"#;
const DNS: &str = r#"dns = { address = "109.94.97.83", name = "ns1.example.com" }"#;

#[test]
fn the_staging_range_reads_and_starts_beside_hosts_and_dns() {
    let configuration = configuration(&format!("{HOSTS}{STAGING}"), DNS).unwrap();
    let public = &configuration.common.ranges[1];
    let spans: Vec<(u16, u16)> = public
        .only
        .iter()
        .flatten()
        .map(|span| (span.first(), span.last()))
        .collect();
    assert_eq!(spans, vec![(20_000, 29_999), (61_000, 65_535)]);
    assert_eq!(configuration.check(), Ok(()));
    assert_eq!(
        public.spans(),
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
}

#[test]
fn a_ports_range_on_an_address_with_hosts_must_name_its_ports() {
    let configuration = configuration(&format!("{HOSTS}{UNBOUNDED}"), "").unwrap();
    assert_eq!(
        configuration.check(),
        Err(OnlyMissing {
            range: RangeName::from(String::from("public")),
            sharer: Sharer::Hosts(RangeName::from(String::from("web"))),
        })
    );
}

#[test]
fn a_ports_range_on_the_address_of_this_nodes_dns_listener_must_name_its_ports() {
    let configuration = configuration(UNBOUNDED, DNS).unwrap();
    assert_eq!(
        configuration.check(),
        Err(OnlyMissing {
            range: RangeName::from(String::from("public")),
            sharer: Sharer::Dns(OutsideAddress::from(String::from("109.94.97.83"))),
        })
    );
}

#[test]
fn a_ports_range_of_its_own_needs_no_spans() {
    let configuration = configuration(UNBOUNDED, "").unwrap();
    assert_eq!(configuration.check(), Ok(()));
}

#[test]
fn spans_that_are_empty_backwards_or_start_at_zero_are_refused() {
    for only in [
        "[]",
        "[{ from = 30000, to = 20000 }]",
        "[{ from = 0, to = 10 }]",
        "[{ from = 1, to = 65536 }]",
        "[{ from = 1 }]",
    ] {
        let range = format!(
            r#"{{ name = "public", use = "ports", blocks = ["203.0.113.0/30"], only = {only} }},"#
        );
        assert!(configuration(&range, "").is_err(), "{only}");
    }
}
