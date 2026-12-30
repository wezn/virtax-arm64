use super::*;

fn machines() -> Block {
    Block::parse("10.64.0.0/10").expect("a block")
}

const OUT: &str = "-A DOCKER-USER -s 10.64.0.0/10 -j ACCEPT";
const BACK: &str =
    "-A DOCKER-USER -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT";

/// `iptables -S` of a host with Docker, FORWARD dropping by default and
/// jumping to DOCKER-USER first, with `rules` in DOCKER-USER before Docker's
/// own return.
fn docker(rules: &[&str]) -> String {
    let mut said = vec![
        "-P INPUT ACCEPT",
        "-P FORWARD DROP",
        "-P OUTPUT ACCEPT",
        "-N DOCKER-USER",
        "-N DOCKER-FORWARD",
        "-A FORWARD -j DOCKER-USER",
        "-A FORWARD -j DOCKER-FORWARD",
    ];
    said.extend(rules);
    said.push("-A DOCKER-USER -j RETURN");
    said.join("\n")
}

/// `iptables -S` of a host without Docker, FORWARD dropping by default, with
/// `rules` in FORWARD.
fn bare(rules: &[&str]) -> String {
    let mut said = vec!["-P FORWARD DROP"];
    said.extend(rules);
    said.join("\n")
}

#[test]
fn the_warning_s_own_two_lines_let_the_machines_through() {
    assert_eq!(in_iptables(&docker(&[BACK, OUT]), machines()), None);
    assert_eq!(in_iptables(&docker(&[OUT, BACK]), machines()), None);
    let forward = [
        "-A FORWARD -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT",
        "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
    ];
    assert_eq!(in_iptables(&bare(&forward), machines()), None);
}

#[test]
fn each_shape_the_lines_advise_lets_the_machines_through() {
    for (rules, why) in [
        (
            vec![
                "-A FORWARD -s 10.0.0.0/8 -j ACCEPT",
                "-A FORWARD -d 10.0.0.0/8 -j ACCEPT",
            ],
            "blocks that hold the machines' own, each way",
        ),
        (
            vec![
                "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
                "-A FORWARD -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT",
            ],
            "the answers by their state alone",
        ),
        (
            vec![
                "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
                "-A FORWARD -d 10.64.0.0/10 -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT",
            ],
            "the states in the other order",
        ),
        (vec!["-A FORWARD -j ACCEPT"], "every packet accepted"),
        (
            vec!["-A FORWARD -s 0.0.0.0/0 -j ACCEPT"],
            "every source accepted",
        ),
        (
            vec![
                "-A FORWARD -i docker0 -j ACCEPT",
                "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
                "-A FORWARD -d 10.64.0.0/10 -j ACCEPT",
            ],
            "an accept of something else before them drops nothing",
        ),
    ] {
        assert_eq!(in_iptables(&bare(&rules), machines()), None, "{why}");
    }
}

#[test]
fn a_rule_of_any_other_shape_is_still_warned_of() {
    let forward = |rule: &str| bare(&[rule, "-A FORWARD -d 10.64.0.0/10 -j ACCEPT"]);
    for (said, why) in [
        (forward("-A FORWARD -s 10.64.0.0/10 -i eth9 -j ACCEPT"), "another interface"),
        (forward("-A FORWARD -s 10.64.0.0/10 -o docker0 -j ACCEPT"), "another way out"),
        (
            forward("-A FORWARD -s 10.64.0.0/10 -p tcp -m tcp --dport 443 -j ACCEPT"),
            "one port alone",
        ),
        (
            bare(&["-A FORWARD -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT"]),
            "the answers' line without the line out",
        ),
        (bare(&["-A FORWARD -s 10.64.0.0/10 -j ACCEPT"]), "the line out without the answers'"),
        (forward("-A FORWARD ! -s 10.64.0.0/10 -j ACCEPT"), "a negated source"),
        (
            bare(&[
                "-A FORWARD -s 10.64.0.0/10 -j DROP",
                "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
                "-A FORWARD -d 10.64.0.0/10 -j ACCEPT",
            ]),
            "a drop before them",
        ),
        (
            bare(&[
                "-A FORWARD -s 10.64.0.0/10 -j REJECT --reject-with icmp-port-unreachable",
                "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
                "-A FORWARD -d 10.64.0.0/10 -j ACCEPT",
            ]),
            "a reject before them",
        ),
        (
            forward("-A FORWARD -s 10.64.0.0/10 -m time --timestart 03:00:00 --timestop 03:01:00 -j ACCEPT"),
            "a match of the time",
        ),
        (
            forward("-A FORWARD -s 10.64.0.0/10 -m set --match-set nobody src -j ACCEPT"),
            "a match of a set",
        ),
        (
            forward("-A FORWARD -m comment --comment \"10.0.0.0/8 left for later\" -j ACCEPT"),
            "an address in a comment",
        ),
        (docker(&["-A DOCKER-USER -j RETURN", OUT, BACK]), "after Docker's chain returned"),
        (
            "-P FORWARD DROP\n-N DOCKER-USER\n-A DOCKER-USER -s 10.64.0.0/10 -j ACCEPT\n-A DOCKER-USER -d 10.64.0.0/10 -j ACCEPT".to_owned(),
            "in Docker's chain, which FORWARD never jumps to",
        ),
        (forward("-A FORWARD -s 10.64.0.0/10 -j ACCEPT-LATER"), "a chain named after ACCEPT"),
        (
            bare(&[
                "-A FORWARD -j ufw-before-forward",
                "-A FORWARD -s 10.64.0.0/10 -j ACCEPT",
                "-A FORWARD -d 10.64.0.0/10 -j ACCEPT",
            ]),
            "a jump to a chain not read, before them",
        ),
        (forward("-A FORWARD -s 10.64.0.0/16 -j ACCEPT"), "a block that holds part of theirs"),
        (forward("-A FORWARD -s 192.168.0.0/16 -j ACCEPT"), "another block"),
    ] {
        let dropping = in_iptables(&said, machines());
        assert!(dropping.is_some(), "{why}: {said}");
    }
}

#[test]
fn a_chain_that_accepts_by_default_drops_nothing() {
    assert_eq!(
        in_iptables(
            "-P FORWARD ACCEPT\n-A FORWARD -s 192.168.0.0/16 -j DROP",
            machines()
        ),
        None
    );
    assert_eq!(
        in_iptables("", machines()),
        None,
        "nothing said, nothing judged"
    );
}

#[test]
fn the_lines_go_in_docker_s_chain_where_the_host_has_it() {
    assert_eq!(
        in_iptables(&docker(&[]), machines()),
        Some(Dropping {
            chain: String::from("chain FORWARD"),
            into: Into::DockerUser,
        })
    );
    assert_eq!(
        in_iptables(&bare(&[]), machines()).map(|dropping| dropping.into),
        Some(Into::Forward)
    );
}

/// What `nft list ruleset` said in a namespace of its own after iptables-nft
/// set FORWARD's policy to drop, made DOCKER-USER with Docker's return and
/// jumped to it, and inserted the warning's two lines there.
const NFT_LET_THROUGH: &str = "# Warning: table ip filter is managed by iptables-nft, do not touch!
table ip filter {
\tchain FORWARD {
\t\ttype filter hook forward priority filter; policy drop;
\t\tcounter packets 0 bytes 0 jump DOCKER-USER
\t}

\tchain DOCKER-USER {
\t\tip daddr 10.64.0.0/10 ct state related,established counter packets 0 bytes 0 accept
\t\tip saddr 10.64.0.0/10 counter packets 0 bytes 0 accept
\t\tcounter packets 0 bytes 0 return
\t}
}
";

#[test]
fn nft_s_words_for_the_two_lines_let_the_machines_through() {
    assert_eq!(in_nft(NFT_LET_THROUGH, machines()), None);
    let by_hand = "table inet filter {\n\tchain forward {\n\t\ttype filter hook forward priority 0; policy drop;\n\t\tip saddr 10.64.0.0/10 accept\n\t\tct state established,related accept\n\t}\n}\n";
    assert_eq!(in_nft(by_hand, machines()), None);
}

#[test]
fn nft_s_words_for_any_other_shape_are_still_warned_of() {
    let with = |rules: &str| {
        format!(
            "table ip filter {{\n\tchain FORWARD {{\n\t\ttype filter hook forward priority filter; policy drop;\n{rules}\t}}\n}}\n"
        )
    };
    for (said, why) in [
        (
            with("\t\tip saddr 10.64.0.0/10 accept\n"),
            "out without the answers",
        ),
        (
            with(
                "\t\tip saddr 10.64.0.0/10 iifname \"eth9\" accept\n\t\tct state related,established accept\n",
            ),
            "another interface",
        ),
        (
            with(
                "\t\tip saddr 10.64.0.0/10 tcp dport 443 accept\n\t\tct state related,established accept\n",
            ),
            "one port alone",
        ),
        (
            with(
                "\t\tip saddr 10.64.0.0/10 drop\n\t\tip saddr 10.64.0.0/10 accept\n\t\tct state related,established accept\n",
            ),
            "a drop before them",
        ),
        (
            with("\t\tip saddr != 10.64.0.0/10 accept\n\t\tct state related,established accept\n"),
            "a negated source",
        ),
        (
            with(
                "\t\tjump ufw-before-forward\n\t\tip saddr 10.64.0.0/10 accept\n\t\tct state related,established accept\n",
            ),
            "a jump to a chain not read, before them",
        ),
        (
            NFT_LET_THROUGH.replace(
                "\t\tip daddr",
                "\t\tcounter packets 0 bytes 0 return\n\t\tip daddr",
            ),
            "after Docker's chain returned",
        ),
        (
            NFT_LET_THROUGH.replace("\t\tcounter packets 0 bytes 0 jump DOCKER-USER\n", ""),
            "in Docker's chain, which FORWARD never jumps to",
        ),
    ] {
        assert!(in_nft(&said, machines()).is_some(), "{why}: {said}");
    }
}

#[test]
fn nft_tables_that_see_no_ipv4_or_are_the_worker_s_own_are_not_judged() {
    let own = "table inet virtax-fabric {\n\tchain passed {\n\t\ttype filter hook forward priority filter - 10; policy drop;\n\t}\n}\n";
    assert_eq!(in_nft(own, machines()), None);
    let six = "table ip6 filter {\n\tchain FORWARD {\n\t\ttype filter hook forward priority filter; policy drop;\n\t}\n}\n";
    assert_eq!(in_nft(six, machines()), None);
    assert_eq!(
        in_nft(
            &NFT_LET_THROUGH.replace("ip saddr", "ip6 saddr"),
            machines()
        )
        .map(|dropping| dropping.chain),
        Some(String::from("table ip filter, chain FORWARD"))
    );
}

#[test]
fn a_block_holds_only_every_address_of_another() {
    let block = |text: &str| Block::parse(text).expect("a block");
    assert!(block("10.0.0.0/8").holds(machines()));
    assert!(block("0.0.0.0/0").holds(machines()));
    assert!(!block("10.64.0.0/16").holds(machines()));
    assert!(!block("10.128.0.0/10").holds(machines()));
    assert_eq!(Block::parse("10.64.0.0/33"), None);
    assert_eq!(Block::parse("nothing"), None);
}
