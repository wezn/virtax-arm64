use std::net::Ipv4Addr;

use virtax_forward_path::Into;

use super::*;

fn machines() -> Block {
    Block::new(Ipv4Addr::new(10, 64, 0, 0), 10).expect("a block")
}

/// What `nft list ruleset` gives on a host with Docker, through iptables-nft,
/// with `extra` among the DOCKER-USER chain's rules.
fn docker(extra: &str) -> String {
    format!(
        "table ip filter {{
\tchain DOCKER {{
\t}}
\tchain DOCKER-USER {{
{extra}\t}}
\tchain FORWARD {{
\t\ttype filter hook forward priority filter; policy drop;
\t\tcounter packets 0 bytes 0 jump DOCKER-USER
\t\tcounter packets 0 bytes 0 jump DOCKER-FORWARD
\t}}
}}
table ip nat {{
\tchain POSTROUTING {{
\t\ttype nat hook postrouting priority srcnat; policy accept;
\t\tip saddr 172.17.0.0/16 oifname != \"docker0\" counter masquerade
\t}}
}}
table inet virtax-fabric {{
\tchain passed {{
\t\ttype filter hook forward priority filter - 10; policy accept;
\t}}
}}
"
    )
}

#[test]
fn a_forward_chain_that_drops_by_default_and_names_no_block_of_the_machines_drops_them() {
    assert_eq!(
        dropping(Some(&docker("")), None, machines()),
        Some(Dropping {
            chain: String::from("table ip filter, chain FORWARD"),
            into: Into::DockerUser,
        })
    );
}

#[test]
fn a_rule_that_names_the_machines_block_or_a_wider_one_lets_them_through() {
    for named in [
        "\t\tip saddr 10.64.0.0/10 counter packets 0 bytes 0 accept\n\t\tip daddr 10.64.0.0/10 ct state related,established counter packets 0 bytes 0 accept\n",
        "\t\tip saddr 10.0.0.0/8 accept\n\t\tct state established,related accept\n",
    ] {
        assert_eq!(
            dropping(Some(&docker(named)), None, machines()),
            None,
            "{named}"
        );
    }
    assert!(
        dropping(
            Some(&docker("\t\tip saddr 10.64.0.0/10 accept\n")),
            None,
            machines()
        )
        .is_some(),
        "out alone, with no way back for the answers"
    );
    assert!(
        dropping(
            Some(&docker("\t\tip saddr 10.64.0.0/16 accept\n")),
            None,
            machines()
        )
        .is_some(),
        "a narrower block lets only part of them through"
    );
    assert!(
        dropping(
            Some(&docker("\t\tip saddr 172.17.0.0/16 accept\n")),
            None,
            machines()
        )
        .is_some(),
        "another block lets none of them"
    );
}

#[test]
fn a_forward_chain_that_accepts_by_default_and_the_workers_own_tables_drop_nothing() {
    let accepting = docker("").replace("policy drop", "policy accept");
    assert_eq!(dropping(Some(&accepting), None, machines()), None);
    let own = "table inet virtax-fabric {\n\tchain passed {\n\t\ttype filter hook forward priority filter - 10; policy drop;\n\t}\n}\n";
    assert_eq!(
        dropping(Some(own), None, machines()),
        None,
        "the worker's own tables are not the host's"
    );
    assert_eq!(
        dropping(None, None, machines()),
        None,
        "nothing read, nothing said"
    );
}

#[test]
fn iptables_legacy_rules_are_read_as_well() {
    let rules = "-P INPUT ACCEPT\n-P FORWARD DROP\n-P OUTPUT ACCEPT\n-N DOCKER-USER\n-A FORWARD -j DOCKER-USER\n";
    assert_eq!(
        dropping(Some(""), Some(rules), machines()),
        Some(Dropping {
            chain: String::from("iptables-legacy, chain FORWARD"),
            into: Into::DockerUser,
        })
    );
    let let_through = format!(
        "{rules}-A DOCKER-USER -s 10.64.0.0/10 -j ACCEPT\n-A DOCKER-USER -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT\n"
    );
    assert_eq!(dropping(None, Some(&let_through), machines()), None);
    let ufw = "-P FORWARD DROP\n-N ufw-before-forward\n-A FORWARD -j ufw-before-forward\n";
    assert_eq!(
        dropping(None, Some(ufw), machines()).map(|dropping| dropping.into),
        Some(Into::Forward)
    );
}

#[test]
fn the_lines_let_the_machines_out_and_their_answers_in() {
    let dropping = dropping(Some(&docker("")), None, machines()).expect("drops");
    assert_eq!(
        lines(&dropping, machines()),
        "iptables -I DOCKER-USER -s 10.64.0.0/10 -j ACCEPT; iptables -I DOCKER-USER -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT"
    );
}

#[test]
fn it_is_said_once_and_again_only_after_a_change() {
    let said = Looks::new();
    assert!(
        !say(&said, None, machines()),
        "nothing to say of a host that drops nothing"
    );
    let drops = dropping(Some(&docker("")), None, machines());
    assert!(
        say(&said, drops.clone(), machines()),
        "said when first found"
    );
    assert!(
        !say(&said, drops.clone(), machines()),
        "not said again while it holds"
    );
    assert!(say(&said, None, machines()), "said once it no longer drops");
    assert!(!say(&said, None, machines()), "and not again");
    assert!(
        say(&said, drops, machines()),
        "said again once it drops again"
    );
}

#[test]
fn a_chain_is_judged_by_its_own_policy_not_one_after_it() {
    let ruleset = "table ip filter {
\tchain INPUT {
\t\ttype filter hook input priority filter; policy accept;
\t}
\tchain FORWARD {
\t\ttype filter hook forward priority filter; policy accept;
\t}
\tchain OUTPUT {
\t\ttype filter hook output priority filter; policy drop;
\t}
}
";
    assert_eq!(dropping(Some(ruleset), None, machines()), None);
    let dropping_one = ruleset.replace(
        "hook forward priority filter; policy accept",
        "hook forward priority filter; policy drop",
    );
    assert_eq!(
        dropping(Some(&dropping_one), None, machines()).map(|dropping| dropping.chain),
        Some(String::from("table ip filter, chain FORWARD"))
    );
}

#[test]
fn a_table_of_ipv6_alone_is_not_on_machines_way() {
    let six = docker("").replace("table ip filter", "table ip6 filter");
    assert_eq!(
        dropping(Some(&six), None, machines()),
        None,
        "machines send IPv4"
    );
    let inet = docker("").replace("table ip filter", "table inet filter");
    assert!(
        dropping(Some(&inet), None, machines()).is_some(),
        "inet sees IPv4 too"
    );
}

#[test]
fn only_a_rule_that_accepts_lets_the_machines_through() {
    let dropping_all = "\t\tip saddr 0.0.0.0/0 tcp dport 25 drop\n";
    assert!(
        dropping(Some(&docker(dropping_all)), None, machines()).is_some(),
        "a block named by a rule that drops lets nothing through"
    );
    let rules = "-P FORWARD DROP\n-A FORWARD -s 0.0.0.0/0 -p tcp --dport 25 -j DROP\n";
    assert!(dropping(None, Some(rules), machines()).is_some());
    let accepting = "-P FORWARD DROP\n-A FORWARD -s 0.0.0.0/0 -j ACCEPT\n";
    assert_eq!(dropping(None, Some(accepting), machines()), None);
}

#[test]
fn a_program_that_runs_too_long_is_ended_and_read_as_failed() {
    let started = std::time::Instant::now();
    assert_eq!(
        read("sleep", &["10"], Duration::from_millis(200)),
        Read::Failed
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        read("virtax-no-such-program", &[], Duration::from_secs(1)),
        Read::Absent
    );
    assert_eq!(read("false", &[], Duration::from_secs(1)), Read::Failed);
    assert_eq!(
        read("echo", &["-n", "rules"], Duration::from_secs(1)),
        Read::Rules(String::from("rules"))
    );
}

#[test]
fn a_read_that_fails_leaves_the_last_word_as_it_was() {
    let drops = dropping(Some(&docker("")), None, machines());
    assert_eq!(
        combined(Some(None), &Read::Failed, machines()),
        None,
        "iptables-legacy there but busy: no word, not rules that drop nothing"
    );
    assert_eq!(
        combined(None, &Read::Absent, machines()),
        None,
        "nft not read"
    );
    assert_eq!(
        combined(Some(None), &Read::Absent, machines()),
        Some(None),
        "a host without iptables-legacy is read by nft alone"
    );
    assert_eq!(
        combined(Some(drops.clone()), &Read::Rules(String::new()), machines()).flatten(),
        drops
    );
}
