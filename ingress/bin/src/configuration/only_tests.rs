use super::*;

fn parse(only: &str) -> Result<Configuration, Unusable> {
    Configuration::parse(&format!(
        r#"
        [common]
        controls = [{{ name = "ctl-0", at = "10.0.0.1" }}]
        node_key = "node"
        ranges = [
            {{ name = "web", use = "hosts", blocks = ["109.94.97.83/32"] }},
            {{ name = "public", use = "ports", blocks = ["109.94.97.83/32"]{only} }},
        ]

        [own]
        name = "ctl-0"
        at = "10.0.0.1"
        addresses = ["109.94.97.83"]
        dns = {{ address = "109.94.97.83", name = "ns1.example.com" }}
        "#
    ))
    .unwrap()
}

#[test]
fn an_ingress_node_starts_on_one_address_with_hosts_dns_and_the_ports_it_names() {
    let configuration =
        parse(", only = [{ from = 20000, to = 29999 }, { from = 61000, to = 65535 }]").unwrap();
    assert_eq!(configuration.ranges.len(), 2);
    assert!(configuration.holds("109.94.97.83".parse().unwrap()));
}

#[test]
fn an_ingress_node_does_not_start_when_the_ports_range_names_no_ports() {
    assert!(matches!(parse(""), Err(Unusable::OnlyMissing(_))));
}
