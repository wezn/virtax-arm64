use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::Instant;
use virtax_cluster::{Control, raft};

use super::machine::{self, Preface, Unanswered};
use super::preface::Ends;

pub const API: u16 = 7400;
pub const CONSOLE: u16 = 7480;
const PATIENCE: Duration = Duration::from_secs(2);
const WAIT: Duration = Duration::from_secs(10);
const AGAIN: Duration = Duration::from_millis(250);

/// The address this node connects to the control nodes and the console
/// from: the one it is at, or, at a name, the lowest IPv4 address the name
/// last resolved to, followed while the node runs. A control node tells an
/// ingress node by it.
#[derive(Clone, Debug)]
pub struct Source {
    at: String,
    known: std::sync::Arc<std::sync::RwLock<Option<std::net::IpAddr>>>,
}

/// How often a name this node is at is resolved again.
const RESOLVED_EVERY: Duration = Duration::from_secs(30);

impl Source {
    /// The address `at` names now, followed from now on while it is a name.
    pub async fn following(at: String) -> Self {
        let known =
            std::sync::Arc::new(std::sync::RwLock::new(virtax_cluster::known_by(&at).await));
        let from = Self { at, known };
        if from.at.parse::<std::net::IpAddr>().is_err() {
            let following = from.clone();
            tokio::spawn(async move {
                let mut failed = 0;
                loop {
                    tokio::time::sleep(RESOLVED_EVERY).await;
                    let now = virtax_cluster::known_by(&following.at).await;
                    let mut known = following
                        .known
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *known = next(*known, &mut failed, now);
                }
            });
        }
        from
    }

    #[cfg(test)]
    pub fn at(address: std::net::IpAddr) -> Self {
        Self {
            at: address.to_string(),
            known: std::sync::Arc::new(std::sync::RwLock::new(Some(address))),
        }
    }

    fn now(&self) -> Option<std::net::IpAddr> {
        *self
            .known
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// How many rounds running this node's name may fail to resolve before it
/// dials unbound: one who answered for the name once is not its address
/// for good.
const FAILED_AT_MOST: u32 = 2;

/// What this node's name is known by after a round that resolved it to
/// `now`, `failed` rounds having failed before it.
fn next(
    known: Option<std::net::IpAddr>,
    failed: &mut u32,
    now: Option<std::net::IpAddr>,
) -> Option<std::net::IpAddr> {
    match now {
        Some(now) => {
            *failed = 0;
            Some(now)
        }
        None => {
            *failed += 1;
            known.filter(|_| *failed < FAILED_AT_MOST)
        }
    }
}

/// When this node last said it cannot connect from its address.
static SAID_NOT_FROM: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(super) fn not_from_said(at: &str, error: &dyn std::fmt::Display) {
    use std::sync::atomic::Ordering;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let before = SAID_NOT_FROM.load(Ordering::Relaxed);
    if now.saturating_sub(before) >= 60
        && SAID_NOT_FROM
            .compare_exchange(before, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::warn!(at, %error, "this ingress node cannot connect to the control nodes from the address it is at, as when that is a translated address: its calls reach them from another, and from the fourteenth rules every caller behind it is counted together, under that address");
    }
}

#[derive(Clone)]
pub struct Controls {
    all: Vec<Control>,
    leading: watch::Receiver<Option<u64>>,
    vouch: Option<virtax_cluster::proof::Vouch>,
    from: Option<Source>,
}

impl Controls {
    pub fn new(all: Vec<Control>, leading: watch::Receiver<Option<u64>>) -> Self {
        Self {
            all,
            leading,
            vouch: None,
            from: None,
        }
    }

    /// These control nodes, reached from `from` alone.
    pub fn from(self, from: Source) -> Self {
        Self {
            from: Some(from),
            ..self
        }
    }

    /// What this node says of a caller, when it has the cluster's node key.
    pub fn vouch(&self) -> Option<&virtax_cluster::proof::Vouch> {
        self.vouch.as_ref()
    }

    /// These control nodes, told who a caller is by what `vouch` says of it.
    pub fn vouching(self, vouch: virtax_cluster::proof::Vouch) -> Self {
        Self {
            vouch: Some(vouch),
            ..self
        }
    }

    /// Dials a control node's API for a caller's connection: by the
    /// fourteenth rules or newer (`carried`) it opens with a header naming
    /// the caller, and what this node says of it.
    pub async fn dial_api(&self, ends: Ends, carried: bool) -> Result<TcpStream, Unanswered> {
        let vouched = self
            .vouch
            .as_ref()
            .filter(|_| carried)
            .map(|vouch| (ends, vouch));
        self.dialled(API, vouched).await
    }

    pub fn in_order(&self) -> Vec<&Control> {
        let leader = *self.leading.borrow();
        let (first, rest): (Vec<&Control>, Vec<&Control>) = self
            .all
            .iter()
            .partition(|control| Some(raft::id(&control.name)) == leader);
        first.into_iter().chain(rest).collect()
    }

    pub async fn dial(&self, port: u16) -> Result<TcpStream, Unanswered> {
        self.dialled(port, None).await
    }

    async fn dialled(
        &self,
        port: u16,
        vouched: Option<(Ends, &virtax_cluster::proof::Vouch)>,
    ) -> Result<TcpStream, Unanswered> {
        let until = Instant::now() + WAIT;
        let mut last = Unanswered::NoControl;
        if self.all.is_empty() {
            return Err(last);
        }
        let from = match &self.from {
            None => None,
            Some(from) => {
                let now = from.now();
                if now.is_none() {
                    not_from_said(&from.at, &"the name it is at resolves to no IPv4 address");
                }
                now
            }
        };
        loop {
            for control in self.in_order() {
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(last);
                }
                let at = format!("{}:{port}", control.at);
                let dialled = match vouched {
                    Some((ends, vouch)) => {
                        machine::dial_vouched_within(at, from, ends, vouch, PATIENCE.min(left))
                            .await
                    }
                    None => {
                        machine::dial_from_within(at, from, Preface::Nothing, PATIENCE.min(left))
                            .await
                    }
                };
                match dialled {
                    Ok(stream) => return Ok(stream),
                    Err(unanswered) => {
                        tracing::debug!(control = %control.name, port, error = %unanswered, "a control node did not answer");
                        last = unanswered;
                    }
                }
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(last);
            }
            tokio::time::sleep(AGAIN.min(left)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    fn control(name: &str, at: &str) -> Control {
        Control {
            name: name.to_owned().into(),
            at: at.to_owned().into(),
        }
    }

    #[test]
    fn the_leader_comes_first_and_every_control_node_follows() {
        let all = vec![
            control("ctl-0", "10.0.0.1"),
            control("ctl-1", "10.0.0.2"),
            control("ctl-2", "10.0.0.3"),
        ];
        let (leads, leading) = watch::channel(None);
        let controls = Controls::new(all, leading);
        let names = |controls: &Controls| -> Vec<String> {
            controls
                .in_order()
                .iter()
                .map(|control| control.name.to_string())
                .collect()
        };
        assert_eq!(names(&controls), ["ctl-0", "ctl-1", "ctl-2"]);
        leads.send_replace(Some(raft::id(&"ctl-1".to_owned().into())));
        assert_eq!(names(&controls), ["ctl-1", "ctl-0", "ctl-2"]);
        leads.send_replace(None);
        assert_eq!(names(&controls), ["ctl-0", "ctl-1", "ctl-2"]);
    }

    async fn names_itself(at: &str, name: &'static str) {
        let listener = tokio::net::TcpListener::bind((at, API)).await.unwrap();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut byte = [0u8; 1];
                    while stream.read_exact(&mut byte).await.is_ok() {
                        stream.write_all(name.as_bytes()).await.unwrap();
                    }
                });
            }
        });
    }

    async fn ask(stream: &mut TcpStream) -> String {
        stream.write_all(b"?").await.unwrap();
        let mut name = [0u8; 5];
        stream.read_exact(&mut name).await.unwrap();
        String::from_utf8(name.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn a_new_leader_takes_new_connections_and_cuts_none_that_are_open() {
        names_itself("127.0.91.1", "ctl-0").await;
        names_itself("127.0.91.2", "ctl-1").await;
        let all = vec![
            control("ctl-0", "127.0.91.1"),
            control("ctl-1", "127.0.91.2"),
        ];
        let (leads, leading) = watch::channel(Some(raft::id(&"ctl-1".to_owned().into())));
        let controls = Controls::new(all, leading);
        let mut open = controls.dial(API).await.unwrap();
        assert_eq!(ask(&mut open).await, "ctl-1");
        leads.send_replace(Some(raft::id(&"ctl-0".to_owned().into())));
        let mut new = controls.dial(API).await.unwrap();
        assert_eq!(ask(&mut new).await, "ctl-0");
        assert_eq!(ask(&mut open).await, "ctl-1");
        leads.send_replace(None);
        assert_eq!(ask(&mut open).await, "ctl-1");
        assert_eq!(ask(&mut new).await, "ctl-0");
    }

    #[tokio::test]
    async fn with_no_control_nodes_nothing_is_dialled() {
        let controls = Controls::new(Vec::new(), watch::channel(None).1);
        assert!(matches!(
            controls.dial(API).await,
            Err(Unanswered::NoControl)
        ));
    }

    #[tokio::test]
    async fn the_api_is_told_who_calls_from_rules_14_and_nothing_before() {
        let listener = tokio::net::TcpListener::bind(("127.0.91.5", API))
            .await
            .unwrap();
        let key: virtax_cluster::configuration::NodeKey =
            toml::Value::String("node".to_owned()).try_into().unwrap();
        let controls = Controls::new(vec![control("ctl-0", "127.0.91.5")], watch::channel(None).1)
            .vouching(virtax_cluster::proof::Vouch::new(&key));
        let ends = Ends {
            caller: "203.0.113.9:50000".parse().unwrap(),
            local: "198.51.100.1:443".parse().unwrap(),
        };
        let vouch = virtax_cluster::proof::Vouch::new(&key);
        let believe = super::super::preface::believing(vouch);
        for (carried, named) in [
            (true, ends.caller),
            (false, "127.0.91.5:0".parse().unwrap()),
        ] {
            let mut dialled = controls.dial_api(ends, carried).await.unwrap();
            let local = dialled.local_addr().unwrap();
            dialled.write_all(b"PRI").await.unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let taken = virtax_program::carried::carried(stream, &believe)
                .await
                .unwrap();
            use tonic::transport::server::Connected as _;
            let caller = taken.connect_info().remote_addr.unwrap();
            match carried {
                true => assert_eq!(caller, named),
                false => assert_eq!(caller, local),
            }
        }
    }

    /// This node connects to control and the console from the address it is
    /// at, whatever other address the host would pick: here a second address
    /// of loopback, while control listens at another. At a name, from the
    /// lowest IPv4 address it resolves to.
    #[tokio::test]
    async fn every_dial_to_control_is_from_the_address_this_node_is_at() {
        let listener = tokio::net::TcpListener::bind(("127.0.91.7", CONSOLE))
            .await
            .unwrap();
        for (from, seen) in [
            (Source::at("127.0.91.8".parse().unwrap()), "127.0.91.8"),
            (Source::following("localhost".to_owned()).await, "127.0.0.1"),
        ] {
            let controls =
                Controls::new(vec![control("ctl-0", "127.0.91.7")], watch::channel(None).1)
                    .from(from);
            let _dialled = controls.dial(CONSOLE).await.unwrap();
            let (_, peer) = listener.accept().await.unwrap();
            assert_eq!(peer.ip().to_string(), seen);
        }
    }

    /// A control node at an IPv6 address is dialled at it: the address and
    /// its port are read apart at the last colon, as a name and its port are.
    #[tokio::test]
    async fn a_control_node_at_an_ipv6_address_is_dialled() {
        // A host with no IPv6 loopback has nothing to dial at: passed over.
        let listener = match tokio::net::TcpListener::bind(("::1", CONSOLE)).await {
            Ok(listener) => listener,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::AddrNotAvailable | std::io::ErrorKind::Unsupported
                ) =>
            {
                println!("passed over: this host has no IPv6 loopback ({error})");
                return;
            }
            Err(error) => panic!("binding [::1]:{CONSOLE}: {error}"),
        };
        let controls = Controls::new(vec![control("ctl-0", "::1")], watch::channel(None).1);
        let _dialled = controls.dial(CONSOLE).await.expect("dialled at [::1]");
        let (_, peer) = listener.accept().await.unwrap();
        assert_eq!(peer.ip().to_string(), "::1");
    }

    /// An address this host does not have, as a translated one, is said and
    /// let go: the connection is carried, from whatever the host picks.
    #[tokio::test]
    async fn an_address_the_host_does_not_have_is_said_and_the_dial_is_made_unbound() {
        let listener = tokio::net::TcpListener::bind(("127.0.91.9", CONSOLE))
            .await
            .unwrap();
        let controls = Controls::new(vec![control("ctl-0", "127.0.91.9")], watch::channel(None).1)
            .from(Source::at("192.0.2.1".parse().unwrap()));
        let _dialled = controls.dial(CONSOLE).await.expect("carried, unbound");
        let (_, peer) = listener.accept().await.unwrap();
        assert!(peer.ip().is_loopback(), "{peer}");
    }

    #[test]
    fn this_node_s_name_failing_two_rounds_running_is_dialled_unbound() {
        let address = Some("10.0.0.2".parse().unwrap());
        let mut failed = 0;
        assert_eq!(
            next(address, &mut failed, None),
            address,
            "one round failed"
        );
        assert_eq!(next(address, &mut failed, None), None, "two rounds running");
        assert_eq!(next(None, &mut failed, address), address);
        assert_eq!(failed, 0);
    }
}
