use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use tonic::{Code, Status};
use virtax_cluster::proto::{Malformed, NotABlock, RecordKind};
use virtax_control_api::port::NotAPort;
use virtax_machine::proto::{
    AddressBlocks, Device, Egress, NotAName, OverLimit, PortOrRange, PortRange, Rule, RuleNotRead,
    device, egress, over_limit, port_or_range, rule, rule_not_read,
};

use crate::failure;

const FROM: usize = 16;
const NAMES: usize = 16;

fn over(what: over_limit::What) -> Status {
    failure::failure(
        Code::InvalidArgument,
        "a name, a label or a tag is longer than it may be, or there are too many of something",
        "virtax.machine.OverLimit",
        &OverLimit { what: what as i32 },
    )
}

/// Whether `to` is a block of addresses: an address and a prefix length no
/// longer than the address, or an address alone, a block of one.
fn a_block(to: &str) -> bool {
    let (address, prefix) = match to.split_once('/') {
        Some((address, prefix)) => (address, Some(prefix)),
        None => (to, None),
    };
    let longest = match address.parse::<IpAddr>() {
        Ok(IpAddr::V4(_)) => 32,
        Ok(IpAddr::V6(_)) => 128,
        Err(_) => return false,
    };
    prefix.is_none_or(|prefix| prefix.parse::<u8>().is_ok_and(|length| length <= longest))
}

fn a_port(port: u32) -> bool {
    (1..=u32::from(u16::MAX)).contains(&port)
}

fn not_a_port(asked: NotAPort) -> Status {
    failure::failure(
        Code::InvalidArgument,
        "this is not a port, or not a span of ports",
        "virtax.control.port.NotAPort",
        &asked,
    )
}

/// The port a request points at, when it points at one.
pub fn pointed(port: Option<u32>) -> Result<(), Status> {
    port.map_or(Ok(()), self::port)
}

fn port(port: u32) -> Result<(), Status> {
    match u16::try_from(port) {
        Ok(_) => Ok(()),
        Err(_) => Err(not_a_port(NotAPort {
            port: Some(port),
            ports: None,
        })),
    }
}

/// A port or a span of ports asked for, refused when a number is above 65535
/// or the span ends before it begins.
pub fn asked(asked: Option<&PortOrRange>) -> Result<(), Status> {
    match asked.and_then(|asked| asked.port_or_range.as_ref()) {
        None => Ok(()),
        Some(port_or_range::PortOrRange::Port(one)) => port(*one),
        Some(port_or_range::PortOrRange::Ports(span)) => {
            match (u16::try_from(span.from), u16::try_from(span.to)) {
                (Ok(from), Ok(to)) if from <= to => Ok(()),
                _ => Err(not_a_port(NotAPort {
                    port: None,
                    ports: Some(PortRange {
                        from: span.from,
                        to: span.to,
                    }),
                })),
            }
        }
    }
}

/// Whether each port is one, from 1 to 65535, and each span goes from a
/// port to the same or a later one.
fn ports_read(ports: &[PortOrRange]) -> bool {
    ports.iter().all(|ports| match &ports.port_or_range {
        Some(port_or_range::PortOrRange::Port(port)) => a_port(*port),
        Some(port_or_range::PortOrRange::Ports(span)) => {
            a_port(span.from) && a_port(span.to) && span.from <= span.to
        }
        None => false,
    })
}

fn not_read(rule: usize, what: rule_not_read::What) -> Status {
    failure::failure(
        Code::InvalidArgument,
        "a part of a rule cannot be read",
        "virtax.machine.RuleNotRead",
        &RuleNotRead {
            rule: u32::try_from(rule).unwrap_or(u32::MAX),
            what: what as i32,
        },
    )
}

/// The part of a rule that cannot be read first, in the order a rule has
/// its parts.
fn unread(rule: &Rule) -> Option<rule_not_read::What> {
    if rule::Action::try_from(rule.action).is_err() {
        Some(rule_not_read::What::Action)
    } else if !a_block(&rule.to) {
        Some(rule_not_read::What::To)
    } else if rule
        .protocol
        .is_some_and(|protocol| rule::Protocol::try_from(protocol).is_err())
    {
        Some(rule_not_read::What::Protocol)
    } else if !ports_read(&rule.ports) {
        Some(rule_not_read::What::Ports)
    } else {
        None
    }
}

/// The first rule that cannot be read, whole, before the list is counted.
fn read(rules: &[Rule]) -> Result<(), Status> {
    rules
        .iter()
        .enumerate()
        .try_for_each(|(at, rule)| match unread(rule) {
            Some(what) => Err(not_read(at, what)),
            None => Ok(()),
        })
}

pub fn rules(egress: Option<&Egress>) -> Result<(), Status> {
    match egress.and_then(|egress| egress.egress.as_ref()) {
        Some(egress::Egress::Rules(rules)) => {
            read(&rules.rules)?;
            if virtax_machine::rules_counted(&rules.rules) > virtax_machine::MOST_RULES {
                return Err(over(over_limit::What::Rules));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub fn devices<'a>(devices: impl IntoIterator<Item = &'a Device>) -> Result<(), Status> {
    devices
        .into_iter()
        .try_for_each(|device| match &device.kind {
            Some(device::Kind::Net(net)) => {
                rules(net.egress.as_ref())?;
                names(&net.names).map(|_| ())
            }
            _ => Ok(()),
        })
}

fn internal_name(name: &str) -> Option<String> {
    let name = name.strip_suffix('.').unwrap_or(name).to_ascii_lowercase();
    let fits = !name.is_empty()
        && name.len() <= 253
        && name.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        });
    fits.then_some(name)
}

pub fn names(names: &[String]) -> Result<Vec<String>, Status> {
    if names.len() > NAMES {
        return Err(over(over_limit::What::Names));
    }
    names
        .iter()
        .map(|name| {
            internal_name(name).ok_or_else(|| {
                failure::failure(
                    Code::InvalidArgument,
                    "a name of a net is not one DNS allows: letters, digits, hyphens and dots, labels of at most 63 and 253 in all",
                    "virtax.machine.NotAName",
                    &NotAName { name: name.clone() },
                )
            })
        })
        .collect()
}

/// The refusal of the first of `from`'s blocks that is no block of
/// addresses, named as given: one the apply would not read, and one whose
/// address is not the block's first (10.50.0.6/24, where 10.50.0.0/24 or
/// 10.50.0.6/32 is meant), which an ingress node would not read as written.
pub fn blocks(from: Option<&AddressBlocks>) -> Result<(), Status> {
    match from
        .into_iter()
        .flat_map(|from| &from.blocks)
        .find(|block| virtax_cluster::apply::Block::parse(block).is_none() || !its_first(block))
    {
        Some(block) => Err(failure::refused(&NotABlock {
            block: block.clone(),
        })),
        None => Ok(()),
    }
}

/// Whether a block's address, as written, is its first: no bit of it under
/// the prefix is set. An address alone is a block of one.
fn its_first(block: &str) -> bool {
    let Some((address, prefix)) = block.split_once('/') else {
        return true;
    };
    let (Ok(address), Ok(prefix)) = (address.parse::<IpAddr>(), prefix.parse::<u32>()) else {
        return false;
    };
    let (number, bits): (u128, u32) = match address {
        IpAddr::V4(address) => (u128::from(u32::from(address)), 32),
        IpAddr::V6(address) => (u128::from(address), 128),
    };
    let under = bits.saturating_sub(prefix);
    let mask = u128::MAX.checked_shr(128 - under).unwrap_or(0);
    under <= bits && number & mask == 0
}

pub fn from(from: Option<&AddressBlocks>) -> Result<(), Status> {
    match from {
        Some(from) if from.blocks.len() > FROM => Err(over(over_limit::What::From)),
        _ => Ok(()),
    }
}

fn name(value: &str) -> bool {
    let value = value.strip_suffix('.').unwrap_or(value);
    !value.is_empty()
        && value.len() <= 253
        && value.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        })
}

fn fits(kind: RecordKind, value: &str) -> bool {
    match kind {
        RecordKind::A => value.parse::<Ipv4Addr>().is_ok(),
        RecordKind::Aaaa => value.parse::<Ipv6Addr>().is_ok(),
        RecordKind::Cname => name(value),
        RecordKind::Txt => true,
        RecordKind::Mx => value.split_once(' ').is_some_and(|(preference, exchange)| {
            preference.parse::<u16>().is_ok() && name(exchange.trim())
        }),
        RecordKind::Caa => {
            let mut parts = value.splitn(3, ' ');
            matches!(
                (parts.next(), parts.next(), parts.next()),
                (Some(flags), Some(tag), Some(text))
                    if flags.parse::<u8>().is_ok()
                        && !tag.is_empty()
                        && tag.bytes().all(|byte| byte.is_ascii_alphanumeric())
                        && text.len() >= 2 && text.starts_with('"') && text.ends_with('"')
            )
        }
    }
}

pub fn values(kind: RecordKind, values: &[String]) -> Result<(), Status> {
    let wrong = values.iter().find(|value| !fits(kind, value));
    match (kind, wrong) {
        (RecordKind::Cname, _) if values.len() > 1 => {
            Err(malformed("a cname record has one value"))
        }
        (_, Some(value)) => Err(malformed(&format!(
            "{value:?} is not a value of a {} record",
            kind.as_str_name()
        ))),
        _ => Ok(()),
    }
}

fn malformed(what: &str) -> Status {
    failure::failure(
        Code::InvalidArgument,
        what,
        "virtax.cluster.Malformed",
        &Malformed {
            what: what.to_owned(),
        },
    )
}

#[cfg(test)]
mod tests {
    use virtax_machine::proto::{PortOrRange, PortRange, Rules, port_or_range};

    use super::*;

    fn from(blocks: &[&str]) -> AddressBlocks {
        AddressBlocks {
            blocks: blocks.iter().map(|block| (*block).to_owned()).collect(),
        }
    }

    /// A block's address is its first: 10.50.0.6/24 is refused, named as
    /// given, as an ingress node would not read it as written; the block it
    /// might mean either way, and an address alone, are taken.
    #[test]
    fn a_block_whose_address_is_not_its_first_is_refused() {
        let refused = blocks(Some(&from(&["10.50.0.0/24", "10.50.0.6/24"]))).unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
        assert!(
            String::from_utf8_lossy(refused.details()).contains("10.50.0.6/24"),
            "named as given: {refused:?}"
        );
        for taken in [
            "10.50.0.0/24",
            "10.50.0.6/32",
            "10.50.0.6",
            "0.0.0.0/0",
            "2001:db8::/32",
            "2001:db8::5/128",
        ] {
            assert!(blocks(Some(&from(&[taken]))).is_ok(), "{taken}");
        }
        for refused in ["2001:db8::5/64", "10.50.0.1/31", "10.50.0.0/33"] {
            assert!(blocks(Some(&from(&[refused]))).is_err(), "{refused}");
        }
    }

    fn port(port: u32) -> PortOrRange {
        PortOrRange {
            port_or_range: Some(port_or_range::PortOrRange::Port(port)),
        }
    }

    fn span(from: u32, to: u32) -> PortOrRange {
        PortOrRange {
            port_or_range: Some(port_or_range::PortOrRange::Ports(PortRange { from, to })),
        }
    }

    fn rule(ports: Vec<PortOrRange>) -> Rule {
        Rule {
            to: "10.0.0.0/8".to_owned(),
            ports,
            ..Default::default()
        }
    }

    fn given(rules: Vec<Rule>) -> Egress {
        Egress {
            egress: Some(egress::Egress::Rules(Rules { rules })),
        }
    }

    fn refused_as_rules(refused: Status) {
        assert_eq!(refused.code(), Code::InvalidArgument);
        let detail: OverLimit =
            virtax_program::failure_detail(&refused, "virtax.machine.OverLimit")
                .expect("the refusal says what is over");
        assert_eq!(detail.what(), over_limit::What::Rules);
    }

    #[test]
    fn a_rule_counts_once_for_each_port_or_span_it_names_and_once_when_it_names_none() {
        let ports = |count: u32| (0..count).map(|at| port(1000 + at)).collect::<Vec<_>>();
        let at_most = given(vec![
            rule(Vec::new()),
            rule(vec![span(80, 90)]),
            rule(ports(30)),
        ]);
        assert!(rules(Some(&at_most)).is_ok(), "1 + 1 + 30 is 32");
        let one_more = given(vec![
            rule(Vec::new()),
            rule(vec![span(80, 90)]),
            rule(ports(31)),
        ]);
        refused_as_rules(rules(Some(&one_more)).unwrap_err());

        let one_rule_over = given(vec![rule(ports(33))]);
        refused_as_rules(rules(Some(&one_rule_over)).unwrap_err());
        let no_ports = given((0..32).map(|_| rule(Vec::new())).collect());
        assert!(rules(Some(&no_ports)).is_ok());
        let spans = given(vec![rule(
            (0..32).map(|at| span(at * 10 + 1, at * 10 + 9)).collect(),
        )]);
        assert!(
            rules(Some(&spans)).is_ok(),
            "a span counts once, whatever it spans"
        );
        let spans_over = given(vec![rule(
            (0..33).map(|at| span(at * 10 + 1, at * 10 + 9)).collect(),
        )]);
        refused_as_rules(rules(Some(&spans_over)).unwrap_err());
    }

    fn not_read_as(refused: Status, rule: u32, what: rule_not_read::What) {
        assert_eq!(refused.code(), Code::InvalidArgument);
        let detail: RuleNotRead =
            virtax_program::failure_detail(&refused, "virtax.machine.RuleNotRead")
                .expect("the refusal says which rule");
        assert_eq!((detail.rule, detail.what()), (rule, what));
    }

    fn to(to: &str, ports: Vec<PortOrRange>) -> Rule {
        Rule {
            to: to.to_owned(),
            ..rule(ports)
        }
    }

    #[test]
    fn a_rule_whose_addresses_or_ports_cannot_be_read_is_refused_by_its_place_in_the_list() {
        let fine = || to("10.0.0.0/8", vec![port(80)]);
        for read in [
            "10.0.0.0/8",
            "203.0.113.7",
            "0.0.0.0/0",
            "203.0.113.7/32",
            "2001:db8::/32",
            "::/0",
        ] {
            assert!(
                rules(Some(&given(vec![to(read, Vec::new())]))).is_ok(),
                "{read}"
            );
        }
        for block in [
            "",
            " ",
            "10.0.0.0/33",
            "10.0.0.0/",
            "10.0.0/8",
            "10.0.0.0/8/8",
            "10.0.0.0/-1",
            "example.com",
            "2001:db8::/129",
        ] {
            not_read_as(
                rules(Some(&given(vec![fine(), to(block, Vec::new())]))).unwrap_err(),
                1,
                rule_not_read::What::To,
            );
        }
        for (ports, wrong) in [
            (
                vec![port(1), port(65535), span(1, 65535), span(80, 80)],
                false,
            ),
            (vec![port(0)], true),
            (vec![port(65536)], true),
            (vec![port(70000)], true),
            (vec![span(0, 80)], true),
            (vec![span(80, 65536)], true),
            (vec![span(90, 80)], true),
            (
                vec![
                    port(80),
                    PortOrRange {
                        port_or_range: None,
                    },
                ],
                true,
            ),
        ] {
            let given = given(vec![fine(), fine(), to("10.0.0.0/8", ports.clone())]);
            match wrong {
                false => assert!(rules(Some(&given)).is_ok(), "{ports:?}"),
                true => not_read_as(
                    rules(Some(&given)).unwrap_err(),
                    2,
                    rule_not_read::What::Ports,
                ),
            }
        }
        not_read_as(
            rules(Some(&given(vec![to("nowhere", vec![port(0)])]))).unwrap_err(),
            0,
            rule_not_read::What::To,
        );
        for (written, what) in [
            (
                Rule {
                    action: 7,
                    ..to("nowhere", vec![port(0)])
                },
                rule_not_read::What::Action,
            ),
            (
                Rule {
                    protocol: Some(9),
                    ..to("10.0.0.0/8", vec![port(0)])
                },
                rule_not_read::What::Protocol,
            ),
            (
                Rule {
                    protocol: Some(9),
                    ..to("nowhere", Vec::new())
                },
                rule_not_read::What::To,
            ),
        ] {
            not_read_as(
                rules(Some(&given(vec![fine(), written]))).unwrap_err(),
                1,
                what,
            );
        }
        for protocol in [
            rule::Protocol::Tcp,
            rule::Protocol::Udp,
            rule::Protocol::Icmp,
        ] {
            let known = Rule {
                action: rule::Action::Deny as i32,
                protocol: Some(protocol as i32),
                ..to("10.0.0.0/8", Vec::new())
            };
            assert!(rules(Some(&given(vec![known]))).is_ok(), "{protocol:?}");
        }
        let unread_and_long = given(vec![
            to("10.0.0.0/8", (1..=40).map(port).collect()),
            to("10.0.0.0/8", vec![port(0)]),
        ]);
        not_read_as(
            rules(Some(&unread_and_long)).unwrap_err(),
            1,
            rule_not_read::What::Ports,
        );
    }

    #[test]
    fn a_device_list_is_refused_when_any_of_its_nets_has_rules_over_the_count() {
        let net = |rules: Vec<Rule>| Device {
            kind: Some(device::Kind::Net(virtax_machine::proto::NetDevice {
                name: "eth0".to_owned(),
                egress: Some(given(rules)),
                ..Default::default()
            })),
        };
        let ports = (0..33).map(|at| port(1000 + at)).collect::<Vec<_>>();
        assert!(devices(&[net(vec![rule(ports[..32].to_vec())])]).is_ok());
        refused_as_rules(devices(&[net(vec![rule(ports)])]).unwrap_err());
    }

    #[test]
    fn a_nets_names_are_names_dns_allows_kept_in_lower_case() {
        let given = |names: &[&str]| {
            names
                .iter()
                .map(|name| String::from(*name))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(&given(&["DB", "db.Backend.internal.", "my-db"])).unwrap(),
            ["db", "db.backend.internal", "my-db"]
        );
        let long = "x".repeat(64);
        let too_long = format!("{}x", "a.".repeat(127));
        for bad in [
            "",
            "under_score",
            "a..b",
            "space d",
            long.as_str(),
            too_long.as_str(),
        ] {
            let refused = names(&given(&[bad])).unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{bad}");
        }
        let many: Vec<String> = (0..17).map(|n| format!("n{n}")).collect();
        assert!(names(&many).is_err());
        assert!(names(&many[..16]).is_ok());
    }
}
