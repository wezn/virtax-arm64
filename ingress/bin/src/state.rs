use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use virtax_cluster::{NodeAddress, NodeName};
use virtax_machine::{MachineId, Phase};

use crate::addresses::AddressBlock;

macro_rules! id {
    ($($name:ident),*) => {$(
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<&str> for $name {
            fn from(id: &str) -> Self {
                Self(id.to_owned())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    )*};
}

id!(
    RangeName,
    HostId,
    ZoneId,
    CertificateId,
    GatewayId,
    SshKeyId
);

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct DnsName(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a name in DNS: {0}")]
pub struct NotAName(String);

impl DnsName {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn parent(&self) -> Option<DnsName> {
        self.0
            .split_once('.')
            .map(|(_, parent)| DnsName(parent.to_owned()))
    }

    pub fn is_within(&self, zone: &DnsName) -> bool {
        self == zone
            || self
                .0
                .strip_suffix(zone.as_str())
                .is_some_and(|label| label.ends_with('.'))
    }
}

impl std::str::FromStr for DnsName {
    type Err = NotAName;

    fn from_str(text: &str) -> Result<Self, NotAName> {
        let name = text.strip_suffix('.').unwrap_or(text).to_ascii_lowercase();
        let fine = !name.is_empty()
            && name.len() <= 253
            && name.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && label
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
            });
        fine.then_some(Self(name))
            .ok_or_else(|| NotAName(text.to_owned()))
    }
}

impl TryFrom<String> for DnsName {
    type Error = NotAName;

    fn try_from(text: String) -> Result<Self, NotAName> {
        text.parse()
    }
}

impl From<DnsName> for String {
    fn from(name: DnsName) -> Self {
        name.0
    }
}

impl fmt::Display for DnsName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub enum HostName {
    Exact(DnsName),
    Wildcard(DnsName),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Cover {
    Exact,
    Wildcard,
}

impl HostName {
    pub fn covers(&self, name: &DnsName) -> Option<Cover> {
        match self {
            Self::Exact(exact) => (exact == name).then_some(Cover::Exact),
            Self::Wildcard(under) => {
                (name.parent().as_ref() == Some(under)).then_some(Cover::Wildcard)
            }
        }
    }
}

impl TryFrom<String> for HostName {
    type Error = NotAName;

    fn try_from(text: String) -> Result<Self, NotAName> {
        match text.strip_prefix("*.") {
            Some(under) => under.parse().map(Self::Wildcard),
            None => text.parse().map(Self::Exact),
        }
    }
}

impl From<HostName> for String {
    fn from(name: HostName) -> Self {
        name.to_string()
    }
}

impl fmt::Display for HostName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exact(name) => write!(f, "{name}"),
            Self::Wildcard(under) => write!(f, "*.{under}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RangeUse {
    Ports,
    Hosts,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeConfig {
    pub name: RangeName,
    #[serde(rename = "use")]
    pub range_use: RangeUse,
    pub blocks: Vec<AddressBlock>,
    #[serde(default)]
    pub only: Vec<Span>,
}

/// Every port from `from` to `to`, both included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Span {
    pub from: u16,
    pub to: u16,
}

impl Span {
    pub fn contains(self, port: u16) -> bool {
        (self.from..=self.to).contains(&port)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Held {
    pub address: IpAddr,
    pub by: NodeName,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Range {
    pub name: RangeName,
    #[serde(rename = "use")]
    pub range_use: RangeUse,
    pub blocks: Vec<AddressBlock>,
    #[serde(default)]
    pub only: Vec<Span>,
    #[serde(default)]
    pub held: Vec<Held>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub name: NodeName,
    pub at: NodeAddress,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    #[serde(deserialize_with = "machine_id")]
    pub id: MachineId,
    pub address: Option<IpAddr>,
    pub on: Option<NodeName>,
    #[serde(with = "PhaseName")]
    pub phase: Phase,
    /// The phase the cluster wants it in; as it is, unless said.
    #[serde(default, deserialize_with = "wanted_phase")]
    pub wanted: Option<Phase>,
    /// What the machine waits on, as the cluster's record says it: among
    /// them, why a wake failed and is tried again.
    #[serde(default)]
    pub waiting: Option<String>,
    #[serde(default)]
    pub nets: Vec<Net>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Net {
    pub name: String,
    pub network: String,
    pub address: Option<IpAddr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Tcp,
    Udp,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortTarget {
    #[serde(deserialize_with = "machine_id")]
    pub machine: MachineId,
    pub net: String,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicPort {
    pub address: IpAddr,
    pub port: u16,
    pub protocol: Protocol,
    pub to: Option<PortTarget>,
    pub from: Option<Vec<AddressBlock>>,
}

#[derive(Deserialize)]
#[serde(remote = "Phase", rename_all = "lowercase")]
enum PhaseName {
    Stopped,
    Running,
    Paused,
    Hibernated,
}

fn wanted_phase<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Phase>, D::Error> {
    #[derive(Deserialize)]
    struct Wanted(#[serde(with = "PhaseName")] Phase);
    Option::<Wanted>::deserialize(deserializer).map(|wanted| wanted.map(|Wanted(phase)| phase))
}

impl Machine {
    /// Whether the machine is between two workers, or starting: not running
    /// yet, and wanted running. A gateway does not take that for a stop.
    pub fn landing(&self) -> bool {
        self.phase == Phase::Stopped && self.wanted == Some(Phase::Running)
    }
}

fn machine_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<MachineId, D::Error> {
    String::deserialize(deserializer).map(MachineId::from)
}

fn machine_ids<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<MachineId>, D::Error> {
    Option::<String>::deserialize(deserializer).map(|id| id.map(MachineId::from))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mode {
    Http { certificate: CertificateId },
    Tls { certificate: CertificateId },
    Pass,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostTarget {
    #[serde(deserialize_with = "machine_id")]
    pub machine: MachineId,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "WrittenHost")]
pub struct Host {
    pub id: HostId,
    pub hostname: HostName,
    pub mode: Mode,
    /// Where the host sends its connections; nothing once the machine it
    /// pointed at has been removed.
    pub to: Option<HostTarget>,
    pub from: Option<Vec<AddressBlock>>,
    pub proxy_protocol: bool,
    /// Whether a connection that arrives while its machine is hibernated
    /// wakes the machine.
    pub wakes: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ModeName {
    Http,
    Tls,
    Pass,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct WrittenHost {
    id: HostId,
    hostname: HostName,
    mode: ModeName,
    #[serde(default)]
    to: Option<HostTarget>,
    certificate: Option<CertificateId>,
    from: Option<Vec<AddressBlock>>,
    #[serde(default)]
    proxy_protocol: bool,
    #[serde(default)]
    wakes: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WrongHost {
    #[error("host {0}: an http or tls host needs a certificate")]
    NoCertificate(HostId),
    #[error("host {0}: a host that passes TLS through has no certificate")]
    Unneeded(HostId),
}

impl TryFrom<WrittenHost> for Host {
    type Error = WrongHost;

    fn try_from(written: WrittenHost) -> Result<Self, WrongHost> {
        let mode = match (written.mode, written.certificate) {
            (ModeName::Http, Some(certificate)) => Mode::Http { certificate },
            (ModeName::Tls, Some(certificate)) => Mode::Tls { certificate },
            (ModeName::Pass, None) => Mode::Pass,
            (ModeName::Http | ModeName::Tls, None) => {
                return Err(WrongHost::NoCertificate(written.id));
            }
            (ModeName::Pass, Some(_)) => return Err(WrongHost::Unneeded(written.id)),
        };
        Ok(Self {
            id: written.id,
            hostname: written.hostname,
            mode,
            to: written.to,
            from: written.from,
            proxy_protocol: written.proxy_protocol,
            wakes: written.wakes,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    pub id: CertificateId,
    pub hostnames: Vec<HostName>,
    pub chain: String,
    pub key: String,
    /// The names in DNS the pair is for, its certificate's DNS names, for
    /// one made elsewhere: none when its certificate has none, and then it
    /// covers no host. Nothing at all for one the cluster issued, which is
    /// for every host it is on.
    #[serde(default)]
    pub names: Option<Vec<String>>,
    /// The pairs it was shown with before this one, newest first: a host
    /// this pair does not cover goes on with the newest of them that does.
    #[serde(default)]
    pub before: Vec<Certificate>,
}

impl Certificate {
    /// Whether this pair is for `host`: one the cluster issued always is;
    /// one made elsewhere by one of its names, or one level under a `*.`
    /// one, as TLS matches it, and never with no name.
    pub fn covers(&self, host: &str) -> bool {
        match &self.names {
            None => true,
            Some(names) => names
                .iter()
                .any(|name| virtax_cluster::apply::covers(name, host)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RecordKind {
    A,
    Aaaa,
    Cname,
    Txt,
    Mx,
    Caa,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DnsRecord {
    pub name: HostName,
    pub kind: RecordKind,
    pub values: Vec<String>,
    pub ttl: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Zone {
    pub id: ZoneId,
    pub domain: DnsName,
    pub name_servers: Vec<DnsName>,
    #[serde(default)]
    pub records: Vec<DnsRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SshKey {
    pub id: SshKeyId,
    pub key: String,
    pub users: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Gateway {
    pub id: GatewayId,
    pub address: IpAddr,
    pub port: u16,
    #[serde(default, deserialize_with = "machine_ids")]
    pub to: Option<MachineId>,
    pub from: Option<Vec<AddressBlock>>,
    pub host_key: String,
    #[serde(default)]
    pub keys: Vec<SshKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Program {
    Api,
    Console,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnName {
    pub program: Program,
    pub hostname: DnsName,
    pub certificate: CertificateId,
    pub from: Option<Vec<AddressBlock>>,
}

#[derive(Debug, Clone, Copy)]
pub enum Served<'a> {
    Own(&'a OwnName),
    Host(&'a Host),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Challenge {
    pub token: String,
    pub answer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct View {
    #[serde(default)]
    pub ranges: Vec<Range>,
    #[serde(default)]
    pub workers: Vec<Worker>,
    #[serde(default)]
    pub machines: Vec<Machine>,
    #[serde(default)]
    pub hosts: Vec<Host>,
    #[serde(default)]
    pub zones: Vec<Zone>,
    #[serde(default)]
    pub certificates: Vec<Certificate>,
    #[serde(default)]
    pub gateways: Vec<Gateway>,
    #[serde(default)]
    pub challenges: Vec<Challenge>,
    #[serde(default)]
    pub ports: Vec<PublicPort>,
    #[serde(default)]
    pub ingresses: Vec<Worker>,
    #[serde(default, rename = "own-names")]
    pub own_names: Vec<OwnName>,
    #[serde(default)]
    pub at: u64,
    /// The cluster applies rules 5 or later: the records of one name are
    /// answered in the order of their keys, not in the order they were set.
    #[serde(default)]
    pub keyed: bool,
    /// The cluster applies rules 14 or later: an API connection copied to a
    /// control node opens with a header naming its caller, vouched for.
    #[serde(default, rename = "carries-callers")]
    pub carries_callers: bool,
    #[serde(skip)]
    pub names: Names,
}

/// Where in a view each name is served: made once for a view, the first
/// time a name is asked of it, so that a name is found as fast among 5,000
/// hosts as among one. A view made from another with `..` keeps the other's;
/// its hosts and own names must then be the other's too.
#[derive(Debug, Clone, Default)]
pub struct Names(OnceLock<Index>);

impl PartialEq for Names {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Names {}

#[derive(Debug, Clone, Default)]
struct Index {
    own: HashMap<String, usize>,
    exact: HashMap<String, usize>,
    under: HashMap<String, usize>,
}

/// Where a name is served in a view: the own name, or the host, at that
/// place in its list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServedAt {
    Own(usize),
    Host(usize),
}

impl Index {
    fn of(view: &View) -> Self {
        let mut index = Self::default();
        for (at, own) in view.own_names.iter().enumerate() {
            index
                .own
                .entry(own.hostname.as_str().to_owned())
                .or_insert(at);
        }
        for (at, host) in view.hosts.iter().enumerate() {
            let (names, name) = match &host.hostname {
                HostName::Exact(name) => (&mut index.exact, name),
                HostName::Wildcard(under) => (&mut index.under, under),
            };
            names.entry(name.as_str().to_owned()).or_insert(at);
        }
        index
    }

    fn host(&self, name: &DnsName) -> Option<usize> {
        self.exact.get(name.as_str()).copied().or_else(|| {
            let (_, parent) = name.as_str().split_once('.')?;
            self.under.get(parent).copied()
        })
    }
}

impl View {
    pub fn held_by<'a>(
        &'a self,
        node: &'a NodeName,
    ) -> impl Iterator<Item = (IpAddr, RangeUse)> + 'a {
        self.ranges.iter().flat_map(move |range| {
            range
                .held
                .iter()
                .filter(move |held| &held.by == node)
                .map(|held| (held.address, range.range_use))
        })
    }

    pub fn machine(&self, id: &MachineId) -> Option<&Machine> {
        self.machines.iter().find(|machine| &machine.id == id)
    }

    pub fn worker(&self, name: &NodeName) -> Option<&Worker> {
        self.workers.iter().find(|worker| &worker.name == name)
    }

    pub fn certificate(&self, id: &CertificateId) -> Option<&Certificate> {
        self.certificates
            .iter()
            .find(|certificate| &certificate.id == id)
    }

    /// The pair certificate `id` shows for `host`: its own when it covers
    /// the host, else the newest pair before it that does, else none. A new
    /// pair never takes TLS away from the hosts it covers, nor from one it
    /// does not while a pair before still covers it.
    pub fn certificate_for(&self, id: &CertificateId, host: &str) -> Option<&Certificate> {
        let certificate = self.certificate(id)?;
        std::iter::once(certificate)
            .chain(certificate.before.iter())
            .find(|pair| pair.covers(host))
    }

    fn index(&self) -> &Index {
        self.names.0.get_or_init(|| Index::of(self))
    }

    /// The host for a name: the one of exactly that name, else the
    /// wildcard just above it; the first in the list where two are written
    /// for one.
    pub fn host_for(&self, name: &DnsName) -> Option<&Host> {
        self.index().host(name).map(|at| &self.hosts[at])
    }

    pub fn served_at(&self, name: &DnsName) -> Option<ServedAt> {
        let index = self.index();
        index
            .own
            .get(name.as_str())
            .copied()
            .map(ServedAt::Own)
            .or_else(|| index.host(name).map(ServedAt::Host))
    }

    pub fn served_for(&self, name: &DnsName) -> Option<Served<'_>> {
        self.served_at(name).map(|at| match at {
            ServedAt::Own(at) => Served::Own(&self.own_names[at]),
            ServedAt::Host(at) => Served::Host(&self.hosts[at]),
        })
    }

    pub fn challenge(&self, token: &str) -> Option<&Challenge> {
        self.challenges
            .iter()
            .find(|challenge| challenge.token == token)
    }
}

pub type Learned = watch::Receiver<Arc<View>>;

pub enum Source {
    File(PathBuf),
}

#[derive(Debug, thiserror::Error)]
pub enum Unreadable {
    #[error("cannot read {}", path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot parse {}", path.display())]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
}

const LOOK_EVERY: Duration = Duration::from_secs(1);

pub fn learn(source: Source, stop: CancellationToken) -> Result<Learned, Unreadable> {
    match source {
        Source::File(path) => {
            let text = read(&path)?;
            let (send, learned) = watch::channel(Arc::new(parse(&path, &text)?));
            tokio::spawn(follow(path, text, send, stop));
            Ok(learned)
        }
    }
}

async fn follow(
    path: PathBuf,
    mut seen: String,
    send: watch::Sender<Arc<View>>,
    stop: CancellationToken,
) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(LOOK_EVERY) => {}
        }
        let text = match read(&path) {
            Ok(text) => text,
            Err(error) => {
                tracing::warn!(error = %error, "keeping the state as it was");
                continue;
            }
        };
        if text == seen {
            continue;
        }
        match parse(&path, &text) {
            Ok(view) => {
                tracing::info!(path = %path.display(), "the state changed");
                send.send_replace(Arc::new(view));
            }
            Err(error) => {
                tracing::warn!(error = ?anyhow::Error::from(error), "keeping the state as it was");
            }
        }
        seen = text;
    }
}

fn read(path: &Path) -> Result<String, Unreadable> {
    std::fs::read_to_string(path).map_err(|source| Unreadable::Read {
        path: path.to_owned(),
        source,
    })
}

fn parse(path: &Path, text: &str) -> Result<View, Unreadable> {
    toml::from_str(text).map_err(|source| Unreadable::Parse {
        path: path.to_owned(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(text: &str) -> DnsName {
        text.parse().unwrap()
    }

    #[test]
    fn a_wildcard_covers_one_level_and_no_more() {
        let wildcard = HostName::try_from("*.preview.example.com".to_owned()).unwrap();
        assert_eq!(
            wildcard.covers(&name("a.preview.example.com")),
            Some(Cover::Wildcard)
        );
        assert_eq!(wildcard.covers(&name("preview.example.com")), None);
        assert_eq!(wildcard.covers(&name("a.b.preview.example.com")), None);
    }

    #[test]
    fn names_are_compared_without_case_or_the_last_dot() {
        assert_eq!(name("App.Example.COM."), name("app.example.com"));
        assert!(name("a.example.com").is_within(&name("example.com")));
        assert!(!name("aexample.com").is_within(&name("example.com")));
    }

    const VIEW: &str = r#"
        [[ranges]]
        name = "web"
        use = "hosts"
        blocks = ["198.51.100.0/30"]
        held = [{ address = "198.51.100.1", by = "ingress-0" }, { address = "198.51.100.2", by = "ingress-1" }]

        [[machines]]
        id = "m1"
        address = "10.0.0.2"
        on = "worker-0"
        phase = "running"

        [[hosts]]
        id = "exact"
        hostname = "a.preview.example.com"
        mode = "http"
        certificate = "c1"
        to = { machine = "m1", port = 8080 }

        [[hosts]]
        id = "wild"
        hostname = "*.preview.example.com"
        mode = "pass"
        proxy-protocol = true
        to = { machine = "m1", port = 8443 }
    "#;

    #[test]
    fn the_exact_name_comes_before_the_wildcard() {
        let view: View = toml::from_str(VIEW).unwrap();
        let exact = view.host_for(&name("a.preview.example.com")).unwrap();
        assert_eq!(exact.id.as_str(), "exact");
        let wild = view.host_for(&name("b.preview.example.com")).unwrap();
        assert_eq!(wild.mode, Mode::Pass);
        assert!(wild.proxy_protocol);
        assert!(view.host_for(&name("preview.example.com")).is_none());
    }

    #[test]
    fn a_name_is_served_by_an_own_name_first_then_the_first_host_written_for_it() {
        let written = r#"
            [[own-names]]
            program = "console"
            hostname = "console.example.com"
            certificate = "c1"

            [[hosts]]
            id = "taken"
            hostname = "console.example.com"
            mode = "pass"
            to = { machine = "m1", port = 1 }

            [[hosts]]
            id = "first"
            hostname = "*.example.com"
            mode = "pass"
            to = { machine = "m1", port = 1 }

            [[hosts]]
            id = "second"
            hostname = "*.example.com"
            mode = "pass"
            to = { machine = "m1", port = 2 }

            [[hosts]]
            id = "exact"
            hostname = "a.example.com"
            mode = "pass"
            to = { machine = "m1", port = 3 }
        "#;
        let view: View = toml::from_str(written).unwrap();
        let served = |text: &str| match view.served_for(&name(text)) {
            Some(Served::Own(own)) => format!("own {}", own.hostname),
            Some(Served::Host(host)) => host.id.to_string(),
            None => "none".to_owned(),
        };
        assert_eq!(served("console.example.com"), "own console.example.com");
        assert_eq!(served("b.example.com"), "first");
        assert_eq!(served("A.example.com."), "exact");
        assert_eq!(served("a.b.example.com"), "none");
        assert_eq!(served("example.com"), "none");
        assert_eq!(
            view.clone(),
            view,
            "the index takes no part in comparing views"
        );
    }

    #[test]
    fn a_node_holds_the_addresses_the_state_gives_it() {
        let view: View = toml::from_str(VIEW).unwrap();
        let node: NodeName = toml::Value::String("ingress-0".to_owned())
            .try_into()
            .unwrap();
        let held: Vec<_> = view.held_by(&node).collect();
        assert_eq!(
            held,
            vec![("198.51.100.1".parse().unwrap(), RangeUse::Hosts)]
        );
        assert_eq!(
            view.machine(&MachineId::from("m1")).unwrap().phase,
            Phase::Running
        );
    }

    #[test]
    fn a_pass_host_with_a_certificate_is_refused() {
        let written = r#"
            [[hosts]]
            id = "h"
            hostname = "a.example.com"
            mode = "pass"
            certificate = "c1"
            to = { machine = "m1", port = 1 }
        "#;
        assert!(toml::from_str::<View>(written).is_err());
    }
}
