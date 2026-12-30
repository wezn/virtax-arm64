use std::collections::{BTreeSet, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use hickory_proto::op::{Message, MessageType, Query, ResponseCode};
use hickory_proto::rr::{Name, RData, RecordType};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use virtax_cluster::proto::{
    Host, HostResolved, RangeUse, Zone, ZoneDelegated, change::Change, host,
};
use virtax_cluster::state::State;

use crate::api::Api;

const TICK: Duration = Duration::from_secs(1);
const FIRST: Duration = Duration::from_secs(3);
const MOST: Duration = Duration::from_secs(300);

struct Look {
    next: Instant,
    gap: Duration,
    settled: bool,
}

#[derive(Default)]
struct Looks(HashMap<String, Look>);

impl Looks {
    fn due(&self, id: &str, now: Instant) -> bool {
        self.0.get(id).is_none_or(|look| now >= look.next)
    }

    fn looked(&mut self, id: &str, now: Instant, settled: bool) {
        let gap = match self.0.get(id) {
            Some(look) if look.settled == settled && !settled => (look.gap * 2).min(MOST),
            _ if settled => MOST,
            _ => FIRST,
        };
        self.0.insert(
            String::from(id),
            Look {
                next: now + gap,
                gap,
                settled,
            },
        );
    }

    fn keep(&mut self, ids: &BTreeSet<&str>) {
        self.0.retain(|id, _| ids.contains(id.as_str()));
    }
}
const PATIENCE: Duration = Duration::from_secs(3);
const RESOLVERS: &str = "/etc/resolv.conf";

async fn resolvers() -> Vec<SocketAddr> {
    let read = tokio::task::spawn_blocking(|| std::fs::read_to_string(RESOLVERS)).await;
    resolvers_in(&read.ok().and_then(Result::ok).unwrap_or_default())
}

/// How many resolvers the C library asks at most (glibc's MAXNS).
const MOST_RESOLVERS: usize = 3;

/// The resolvers resolv.conf names, as the resolver of the C library reads
/// them: a `nameserver` line's first word after it, what follows a `#` or a
/// `;` a comment; an IPv6 address with its scope, `%` and an interface's
/// name or number; the first three that read, the rest left.
fn resolvers_in(text: &str) -> Vec<SocketAddr> {
    text.lines()
        .filter_map(|line| line.split(['#', ';']).next())
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            (words.next() == Some("nameserver"))
                .then(|| words.next())
                .flatten()
        })
        .filter_map(resolver)
        .take(MOST_RESOLVERS)
        .collect()
}

/// A nameserver's address, on port 53: an IPv4 or IPv6 one, an IPv6 one
/// with its scope too; none when its scope names no interface here.
fn resolver(address: &str) -> Option<SocketAddr> {
    let Some((address, scope)) = address.split_once('%') else {
        return address
            .parse::<IpAddr>()
            .ok()
            .map(|address| SocketAddr::new(address, 53));
    };
    let address: std::net::Ipv6Addr = address.parse().ok()?;
    let scope = match scope.parse::<u32>() {
        Ok(number) => number,
        Err(_) => {
            let name = std::ffi::CString::new(scope).ok()?;
            // SAFETY: if_nametoindex reads a name that ends in a zero byte.
            let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
            (index != 0).then_some(index)?
        }
    };
    Some(SocketAddr::V6(std::net::SocketAddrV6::new(
        address, 53, 0, scope,
    )))
}

fn dns_name(name: &str) -> String {
    name.trim_end_matches('.').to_lowercase()
}

/// The answer of `resolver` to `query`: what the socket, connected to the
/// resolver alone, hears that answers this query by its id and its
/// question, within [`PATIENCE`]. Anything else heard is not an answer and
/// is passed over; one truncated is no answer, as none is looked for over
/// TCP.
async fn asked(resolver: SocketAddr, query: &Message) -> Option<Message> {
    let question = query.to_vec().ok()?;
    let bind: SocketAddr = match resolver {
        SocketAddr::V4(_) => "0.0.0.0:0".parse().ok()?,
        SocketAddr::V6(_) => "[::]:0".parse().ok()?,
    };
    let socket = UdpSocket::bind(bind).await.ok()?;
    socket.connect(resolver).await.ok()?;
    socket.send(&question).await.ok()?;
    let mut buffer = vec![0; 4096];
    let answer = tokio::time::timeout(PATIENCE, async {
        loop {
            let length = socket.recv(&mut buffer).await.ok()?;
            let Ok(heard) = Message::from_vec(&buffer[..length]) else {
                continue;
            };
            if answers(query, &heard) {
                return Some(heard);
            }
        }
    })
    .await
    .ok()??;
    (!answer.metadata.truncation).then_some(answer)
}

/// Whether `heard` is the answer to `query`: a response, of its id, to its
/// question.
fn answers(query: &Message, heard: &Message) -> bool {
    heard.metadata.message_type == MessageType::Response
        && heard.metadata.id == query.metadata.id
        && heard.queries == query.queries
}

fn query_for(name: &str, kind: RecordType) -> Option<Message> {
    let mut query = Message::query();
    query.metadata.recursion_desired = true;
    query.add_query(Query::query(Name::from_ascii(name).ok()?, kind));
    Some(query)
}

async fn ask(name: &str, kind: RecordType) -> Option<Vec<RData>> {
    let query = query_for(name, kind)?;
    for resolver in resolvers().await {
        let Some(answer) = asked(resolver, &query).await else {
            continue;
        };
        match answer.metadata.response_code {
            ResponseCode::NoError | ResponseCode::NXDomain => {}
            _ => continue,
        }
        return Some(
            answer
                .answers
                .into_iter()
                .map(|record| record.data)
                .collect(),
        );
    }
    None
}

async fn name_servers(domain: &str) -> Option<Vec<String>> {
    let found = ask(domain, RecordType::NS).await?;
    Some(
        found
            .iter()
            .filter_map(|data| match data {
                RData::NS(server) => Some(dns_name(&server.0.to_string())),
                _ => None,
            })
            .collect(),
    )
}

fn asked_name(hostname: &str) -> String {
    match hostname.strip_prefix("*.") {
        Some(below) => format!("virtax-probe.{below}"),
        None => hostname.to_owned(),
    }
}

async fn addresses(hostname: &str) -> Option<BTreeSet<IpAddr>> {
    let name = asked_name(hostname);
    let mut found = BTreeSet::new();
    for kind in [RecordType::A, RecordType::AAAA] {
        for data in ask(&name, kind).await? {
            match data {
                RData::A(address) => found.insert(IpAddr::V4(address.0)),
                RData::AAAA(address) => found.insert(IpAddr::V6(address.0)),
                _ => false,
            };
        }
    }
    Some(found)
}

fn held_for_hosts(state: &State) -> BTreeSet<IpAddr> {
    state
        .table::<virtax_cluster::state::Ranges>()
        .on::<virtax_cluster::state::RangeByUse>(&(RangeUse::Hosts as i32))
        .flat_map(|range| &range.held)
        .filter_map(|held| held.address.parse().ok())
        .collect()
}

fn resolving(found: &BTreeSet<IpAddr>, held: &BTreeSet<IpAddr>) -> bool {
    !found.is_empty() && found.is_subset(held)
}

fn handed(zone: &Zone, found: &[String]) -> bool {
    zone.name_servers
        .iter()
        .any(|ours| found.contains(&dns_name(ours)))
}

fn looked_up(host: &Host) -> bool {
    !matches!(host.dns, Some(host::Dns::Cluster(_)))
}

pub async fn watch(api: Api, stop: CancellationToken) {
    let mut looks = Looks::default();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(TICK) => {}
        }
        if !api.cluster.is_leader() {
            looks = Looks::default();
            continue;
        }
        let state = api.state();
        let hosts = state.table::<virtax_cluster::state::Hosts>();
        let zones = state.table::<virtax_cluster::state::Zones>();
        let known: BTreeSet<&str> = hosts
            .in_order()
            .map(|host| host.id.as_str())
            .chain(zones.in_order().map(|zone| zone.id.as_str()))
            .collect();
        looks.keep(&known);
        let held = held_for_hosts(&state);
        for host in hosts.in_order().filter(|host| looked_up(host)) {
            if !looks.due(&host.id, Instant::now()) {
                continue;
            }
            let Some(found) = addresses(&host.hostname).await else {
                looks.looked(&host.id, Instant::now(), false);
                continue;
            };
            let resolves = resolving(&found, &held);
            looks.looked(&host.id, Instant::now(), resolves);
            if resolves == host.resolves {
                continue;
            }
            tracing::info!(
                host = host.hostname,
                resolves,
                "a host's name changed what it resolves to"
            );
            if let Err(status) = api
                .propose::<Host>(Change::HostResolved(HostResolved {
                    host: host.id.clone(),
                    resolves,
                }))
                .await
            {
                tracing::warn!(%status, host = host.hostname, "whether the host resolves is not recorded");
            }
        }
        for zone in zones.in_order() {
            if !looks.due(&zone.id, Instant::now()) {
                continue;
            }
            let Some(found) = name_servers(&zone.domain).await else {
                looks.looked(&zone.id, Instant::now(), false);
                continue;
            };
            let delegated = handed(zone, &found);
            looks.looked(&zone.id, Instant::now(), delegated);
            if delegated == zone.delegated {
                continue;
            }
            tracing::info!(
                zone = zone.domain,
                delegated,
                "the zone above changed its hand"
            );
            if let Err(status) = api
                .propose::<Zone>(Change::ZoneDelegated(ZoneDelegated {
                    zone: zone.id.clone(),
                    delegated,
                }))
                .await
            {
                tracing::warn!(%status, zone = zone.domain, "whether the zone is delegated is not recorded");
            }
        }
    }
}

#[cfg(test)]
mod asked_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thing_is_looked_at_at_once_then_more_and_more_rarely_until_it_settles() {
        let mut looks = Looks::default();
        let start = Instant::now();
        assert!(looks.due("zon_1", start), "a new zone is looked at at once");
        looks.looked("zon_1", start, false);
        assert!(!looks.due("zon_1", start + Duration::from_secs(2)));
        assert!(looks.due("zon_1", start + FIRST));
        let mut at = start;
        let mut gaps = Vec::new();
        for _ in 0..10 {
            looks.looked("zon_1", at, false);
            let gap = looks.0["zon_1"].gap;
            gaps.push(gap.as_secs());
            at += gap;
        }
        assert_eq!(gaps, [6, 12, 24, 48, 96, 192, 300, 300, 300, 300]);
        looks.looked("zon_1", at, true);
        assert_eq!(looks.0["zon_1"].gap, MOST);
        looks.looked("zon_1", at, false);
        assert_eq!(
            looks.0["zon_1"].gap, FIRST,
            "a thing that comes undone is looked at often again"
        );
        looks.keep(&BTreeSet::new());
        assert!(looks.0.is_empty());
    }

    #[test]
    fn only_a_name_the_cluster_does_not_answer_for_is_looked_up() {
        let theirs = Host {
            dns: Some(host::Dns::Owner(Default::default())),
            ..Default::default()
        };
        let ours = Host {
            dns: Some(host::Dns::Cluster(Default::default())),
            ..Default::default()
        };
        assert!(looked_up(&theirs));
        assert!(!looked_up(&ours));
    }

    #[test]
    fn a_host_resolves_when_every_answer_is_an_address_an_ingress_node_holds() {
        let held: BTreeSet<IpAddr> = ["109.94.97.83".parse().unwrap()].into();
        let only: BTreeSet<IpAddr> = ["109.94.97.83".parse().unwrap()].into();
        let more: BTreeSet<IpAddr> = [
            "109.94.97.83".parse().unwrap(),
            "10.20.63.101".parse().unwrap(),
        ]
        .into();
        assert!(resolving(&only, &held));
        assert!(!resolving(&more, &held));
        assert!(!resolving(&BTreeSet::new(), &held));
        assert_eq!(
            asked_name("*.apps.example.com"),
            "virtax-probe.apps.example.com"
        );
        assert_eq!(asked_name("app.example.com"), "app.example.com");
    }

    #[test]
    fn a_zone_is_delegated_when_the_world_names_one_of_its_name_servers() {
        let zone = Zone {
            name_servers: vec![String::from("ns1.staging.virtax.dev")],
            ..Default::default()
        };
        assert!(handed(&zone, &[String::from("ns1.staging.virtax.dev")]));
        assert!(!handed(&zone, &[String::from("ns.registrar.example")]));
        assert!(!handed(&zone, &[]));
        assert!(!handed(
            &Zone::default(),
            &[String::from("ns1.staging.virtax.dev")]
        ));
    }
}
