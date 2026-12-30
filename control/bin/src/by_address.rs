//! The sign-ins and pairings that need no proof, counted also by the
//! caller's address: this control node lets at most [`AT_ONCE`] of one
//! address be in progress at once that it began.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;

use tonic::Status;

/// How many of one address are in progress at once that this node began,
/// of one kind.
pub const AT_ONCE: usize = 32;

/// How many addresses are kept before every one is looked at again, so that
/// addresses that never come back are let go.
const KEPT_AT_MOST: usize = 2 * virtax_cluster::apply::WAITING_AT_MOST;

/// A caller as it is counted: an IPv4 address, or an IPv6 address's /64.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Caller {
    V4([u8; 4]),
    V6([u8; 8]),
}

impl Caller {
    pub fn of(address: IpAddr) -> Self {
        match address.to_canonical() {
            IpAddr::V4(address) => Self::V4(address.octets()),
            IpAddr::V6(address) => {
                let [a, b, c, d, e, f, g, h, ..] = address.octets();
                Self::V6([a, b, c, d, e, f, g, h])
            }
        }
    }
}

/// The call's header that names the browser a console asks for, as the
/// ingress node that carried its request named it.
pub const BROWSER: &str = "virtax-browser";

/// The call's header with what that ingress node, a node of the cluster,
/// says of [`BROWSER`]: a [`virtax_cluster::proof::Vouch`], in base64.
pub const BROWSER_VOUCH: &str = "virtax-browser-vouch";

/// The call's header with the console's own peer: the node that carried the
/// browser's request to it, which must be an ingress node.
pub const BROWSER_VIA: &str = "virtax-browser-via";

/// What a console says of the browser it asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Browser {
    /// The browser, as an ingress node vouched for it.
    Named(IpAddr),
    /// Not believed, from the ingress node that carried it to the console,
    /// which it is counted under.
    Via(IpAddr),
    /// Not believed, and no ingress node carried it: it is counted under the
    /// call's own peer, whatever it says, so that nobody beside a control
    /// node spends another's count.
    Unknown,
}

/// The browser a console asks for: None when it names none.
pub fn browser(
    metadata: &tonic::metadata::MetadataMap,
    vouch: &virtax_cluster::proof::Vouch,
    ingress: impl Fn(IpAddr) -> bool,
) -> Option<Browser> {
    use base64::Engine as _;
    let via: IpAddr = metadata
        .get(BROWSER_VIA)?
        .to_str()
        .ok()?
        .parse::<IpAddr>()
        .ok()?
        .to_canonical();
    let named = || -> Result<IpAddr, String> {
        if !ingress(via) {
            return Err("no ingress node carried it to the console".to_owned());
        }
        let browser: IpAddr = metadata
            .get(BROWSER)
            .and_then(|named| named.to_str().ok()?.parse().ok())
            .ok_or_else(|| "it names no browser".to_owned())?;
        let said = metadata
            .get(BROWSER_VOUCH)
            .and_then(|said| {
                base64::engine::general_purpose::STANDARD_NO_PAD
                    .decode(said.as_bytes())
                    .ok()
            })
            .ok_or_else(|| "it carries no vouch".to_owned())?;
        believed(
            vouch,
            &virtax_cluster::proof::Vouched::Browser(browser),
            &said,
        )
        .map(|()| browser)
    };
    Some(match named() {
        Ok(browser) => Browser::Named(browser),
        // An ingress node's own vouch that fails: what an operator must see.
        Err(why) if ingress(via) => {
            if virtax_program::carried::once_a_minute_for(via) {
                tracing::warn!(%via, why, "a browser an ingress node names to the console is not believed: it is counted under that ingress node");
            }
            Browser::Via(via)
        }
        Err(why) => {
            virtax_program::carried::not_believed_counted(&why);
            Browser::Unknown
        }
    })
}

/// The nodes of the cluster a caller is told apart from: the control nodes
/// the configuration names, and the ingress members.
pub struct Nodes<'a> {
    pub controls: &'a [virtax_cluster::Control],
    pub state: &'a virtax_cluster::state::State,
}

impl Nodes<'_> {
    pub fn control(&self, address: IpAddr) -> bool {
        is_at(
            self.controls.iter().map(|control| control.at.as_str()),
            address,
        )
    }

    pub fn ingress(&self, address: IpAddr) -> bool {
        let ingresses = self
            .state
            .table::<virtax_cluster::state::Members>()
            .in_order()
            .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
                virtax_cluster::proto::learner::Kind::Ingress(ingress) => Some(ingress.at.as_str()),
                virtax_cluster::proto::learner::Kind::Worker(_) => None,
            });
        is_at(ingresses, address)
    }

    /// Whether `address` is a node's that asks for others: a control node's
    /// or an ingress node's. A worker asks for nobody: its machines reach
    /// the API under its address as anyone outside does, so it is counted as
    /// any caller, and it may vouch for nobody.
    pub fn asks_for_others(&self, address: IpAddr) -> bool {
        self.control(address) || self.ingress(address)
    }
}

fn is_at<'a>(ats: impl IntoIterator<Item = &'a str>, address: IpAddr) -> bool {
    let address = address.to_canonical();
    let known = KNOWN
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    ats.into_iter().any(|at| {
        match at
            .parse::<std::net::SocketAddr>()
            .map(|at| at.ip())
            .or_else(|_| at.parse::<IpAddr>())
        {
            Ok(at) => at.to_canonical() == address,
            Err(_) => known.get(at) == Some(&address),
        }
    })
}

/// What each control or ingress node at a name is known by: the lowest IPv4
/// address its name last resolved to, which it connects from.
static KNOWN: std::sync::LazyLock<std::sync::RwLock<HashMap<String, IpAddr>>> =
    std::sync::LazyLock::new(Default::default);

/// How often the names of the control and ingress nodes are resolved again.
const RESOLVED_EVERY: std::time::Duration = std::time::Duration::from_secs(30);

/// Resolves the names the control nodes and the ingress members are at,
/// now and every [`RESOLVED_EVERY`], into what each is known by, until
/// `stop`. A name that resolves to nothing keeps what it last did.
pub async fn follow_names(
    controls: Vec<virtax_cluster::Control>,
    state: impl Fn() -> std::sync::Arc<virtax_cluster::state::State>,
    stop: tokio_util::sync::CancellationToken,
) {
    let mut failed = HashMap::new();
    loop {
        let state = state();
        let names: std::collections::BTreeSet<String> = controls
            .iter()
            .map(|control| control.at.as_str().to_owned())
            .chain(
                state
                    .table::<virtax_cluster::state::Members>()
                    .in_order()
                    .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
                        virtax_cluster::proto::learner::Kind::Ingress(ingress) => {
                            Some(ingress.at.clone())
                        }
                        virtax_cluster::proto::learner::Kind::Worker(_) => None,
                    }),
            )
            .filter(|at| at.parse::<IpAddr>().is_err())
            .collect();
        drop(state);
        let mut found = Vec::new();
        for name in names {
            let address = virtax_cluster::known_by(&name).await;
            found.push((name, address));
        }
        resolved(
            &mut KNOWN
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            &mut failed,
            found,
        );
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(RESOLVED_EVERY) => {}
        }
    }
}

/// How many rounds running a name may fail to resolve before what it was
/// known by is let go: one who answered for it once is not taken for that
/// node for good.
const FAILED_AT_MOST: u32 = 2;

/// Takes one round of names resolved into `known`: a name that resolved is
/// known by its address; one that failed `FAILED_AT_MOST` rounds running,
/// or is no longer asked for, is let go.
fn resolved(
    known: &mut HashMap<String, IpAddr>,
    failed: &mut HashMap<String, u32>,
    round: Vec<(String, Option<IpAddr>)>,
) {
    let asked: std::collections::HashSet<&String> = round.iter().map(|(name, _)| name).collect();
    known.retain(|name, _| asked.contains(name));
    failed.retain(|name, _| asked.contains(name));
    for (name, address) in round {
        match address {
            Some(address) => {
                failed.remove(&name);
                known.insert(name, address);
            }
            None => {
                let times = failed.entry(name.clone()).or_default();
                *times += 1;
                if *times >= FAILED_AT_MOST {
                    known.remove(&name);
                }
            }
        }
    }
}

/// The address `name` is known by, for a test.
#[cfg(test)]
pub fn known_as(name: &str, address: IpAddr) {
    KNOWN
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(name.to_owned(), address);
}

/// Whether the caller a header of a connection from `named.from` names is
/// believed: only from a node that asks for others, and only with what a
/// node of the cluster says of that very connection. One not believed, for
/// whatever reason, a worker's among them, is dropped, and the connection
/// is counted under its peer's own address; nothing is closed for it.
pub fn judge_carried(
    nodes: &Nodes<'_>,
    vouch: &virtax_cluster::proof::Vouch,
    named: &virtax_program::carried::Named,
    said: Option<&[u8]>,
) -> bool {
    let judged = || -> Result<(), String> {
        if !nodes.asks_for_others(named.from.ip()) {
            return Err("its peer is neither a control nor an ingress node".to_owned());
        }
        let carried = virtax_cluster::proof::Vouched::Carried {
            caller: named.caller,
            called: named.called,
            from: named.from,
            to: named.to,
        };
        believed(
            vouch,
            &carried,
            said.ok_or_else(|| "it carries no vouch".to_owned())?,
        )
    };
    match judged() {
        Ok(()) => true,
        Err(why) => {
            match nodes.asks_for_others(named.from.ip()) {
                // A node that may vouch, whose vouch fails: what an operator
                // must see, once a minute for each such node.
                true if virtax_program::carried::once_a_minute_for(named.from.ip()) => {
                    tracing::warn!(from = %named.from, caller = %named.caller, why, "a caller a control or ingress node names is not believed: the header is dropped, and the connection is counted under that node");
                }
                true => {}
                false => virtax_program::carried::not_believed_counted(&why),
            }
            false
        }
    }
}

/// The caller of `request` as it is counted: the browser a console beside
/// this node names (its peer is loopback, this node's own address or a
/// control node's) as an ingress node vouched for it; or, by the fourteenth
/// rules or newer (`carried`), the caller of the connection: the one an
/// ingress node vouched for, else the address the connection comes from, an
/// ingress node's among them (it begins nothing of its own, so what it
/// carries unbelieved is counted under it), unless it is a control node's.
/// None when its caller cannot be known so: before the fourteenth rules an
/// ingress node's copy cannot be told from a caller of its own.
pub fn caller<T>(
    request: &tonic::Request<T>,
    vouch: &virtax_cluster::proof::Vouch,
    carried: bool,
    nodes: &Nodes<'_>,
) -> Option<Caller> {
    let peer = request.remote_addr()?.ip().to_canonical();
    let beside = peer.is_loopback()
        || request.local_addr().map(|local| local.ip().to_canonical()) == Some(peer)
        || nodes.control(peer);
    if beside && let Some(named) = browser(request.metadata(), vouch, |via| nodes.ingress(via)) {
        return Some(Caller::of(match named {
            Browser::Named(browser) => browser,
            Browser::Via(via) => via,
            Browser::Unknown => peer,
        }));
    }
    (carried && !nodes.control(peer)).then(|| Caller::of(peer))
}

/// Whether what a node said of `vouched` holds; when it does not, why: a
/// node whose clock is off this one's, or a vouch that no node made for
/// this (forged, sent again, or the connection's ends changed on the way, as
/// an address translated between the ingress node and this one changes
/// them).
pub fn believed(
    vouch: &virtax_cluster::proof::Vouch,
    vouched: &virtax_cluster::proof::Vouched,
    said: &[u8],
) -> Result<(), String> {
    use virtax_cluster::proof::Judged;
    match vouch.judge(vouched, said, std::time::SystemTime::now()) {
        Judged::Holds => Ok(()),
        Judged::Off { ahead } => Err(format!(
            "its vouch was made with a clock {ahead} s off this node's, more than {} s",
            virtax_cluster::proof::VOUCHED_WITHIN.as_secs()
        )),
        Judged::Not => Err("its vouch is no node's for this connection: forged, sent again, or its addresses translated on the way".to_owned()),
    }
}

#[derive(Default)]
struct Of {
    asking: usize,
    begun: Vec<String>,
    /// Those proposed whose caller went before the cluster answered: the
    /// cluster may still take them, so each counts while it is held, or
    /// until [`PROPOSED_FOR`] has passed.
    proposed: Vec<(String, std::time::Instant)>,
}

/// How long one proposed whose caller went counts though the cluster does
/// not hold it yet: longer than a proposal is waited for.
const PROPOSED_FOR: std::time::Duration = std::time::Duration::from_secs(60);

impl Of {
    fn kept(&mut self, held: &impl Fn(&str) -> bool) {
        self.begun.retain(|id| held(id));
        self.proposed
            .retain(|(id, at)| held(id) || at.elapsed() < PROPOSED_FOR);
    }

    fn none(&self) -> bool {
        self.asking == 0 && self.begun.is_empty() && self.proposed.is_empty()
    }
}

/// What this node began of one kind, by caller.
pub struct Begun {
    by: Mutex<Option<HashMap<Caller, Of>>>,
}

impl Begun {
    pub const fn new() -> Self {
        Self {
            by: Mutex::new(None),
        }
    }

    /// A turn for `caller` to begin one more, or [`super::access`]'s
    /// TooManyWaiting when [`AT_ONCE`] of it are in progress or being
    /// begun. `held` says whether a begun one is still in the cluster's
    /// state and its time not up.
    pub fn hold(
        &'static self,
        caller: Caller,
        held: impl Fn(&str) -> bool,
        refused: impl FnOnce() -> Status,
    ) -> Result<Hold, Status> {
        let mut by = self
            .by
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let by = by.get_or_insert_with(HashMap::new);
        if by.len() >= KEPT_AT_MOST {
            by.values_mut().for_each(|of| of.kept(&held));
            by.retain(|_, of| !of.none());
        }
        let of = by.entry(caller).or_default();
        of.kept(&held);
        if of.asking + of.begun.len() + of.proposed.len() >= AT_ONCE {
            return Err(refused());
        }
        of.asking += 1;
        Ok(Hold {
            begun: self,
            caller,
            done: false,
            proposing: None,
        })
    }
}

/// One caller's turn to begin one, let go however it ends.
pub struct Hold {
    begun: &'static Begun,
    caller: Caller,
    done: bool,
    proposing: Option<String>,
}

impl Hold {
    /// `id` is about to be proposed: should the caller go before the
    /// cluster answers, it counts all the same, as the cluster may take it.
    pub fn proposing(&mut self, id: &str) {
        self.proposing = Some(id.to_owned());
    }

    /// What was about to be proposed was not, or the cluster refused it:
    /// it counts no more once the caller goes, as nothing of it is held.
    pub fn not_proposed(&mut self) {
        self.proposing = None;
    }

    /// The one begun is `id`: it counts while it is held.
    pub fn begun(mut self, id: String) {
        self.done = true;
        self.with(|of| {
            of.asking = of.asking.saturating_sub(1);
            of.begun.push(id);
        });
    }

    fn with(&self, change: impl FnOnce(&mut Of)) {
        let mut by = self
            .begun
            .by
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(by) = by.as_mut() else { return };
        if let Some(of) = by.get_mut(&self.caller) {
            change(of);
            if of.none() {
                by.remove(&self.caller);
            }
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        if !self.done {
            let proposing = self.proposing.take();
            self.with(|of| {
                of.asking = of.asking.saturating_sub(1);
                if let Some(id) = proposing {
                    of.proposed.push((id, std::time::Instant::now()));
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused() -> Status {
        Status::resource_exhausted("too many")
    }

    #[test]
    fn one_address_begins_at_most_32_and_another_its_own() {
        static BEGUN: Begun = Begun::new();
        let one = Caller::of("203.0.113.9".parse().unwrap());
        for n in 0..AT_ONCE {
            BEGUN
                .hold(one, |_| true, refused)
                .unwrap()
                .begun(format!("a{n}"));
        }
        assert!(BEGUN.hold(one, |_| true, refused).is_err());
        let other = Caller::of("203.0.113.10".parse().unwrap());
        assert!(BEGUN.hold(other, |_| true, refused).is_ok());
    }

    #[test]
    fn one_that_ends_counts_no_more() {
        static BEGUN: Begun = Begun::new();
        let one = Caller::of("203.0.113.9".parse().unwrap());
        for n in 0..AT_ONCE {
            BEGUN
                .hold(one, |_| true, refused)
                .unwrap()
                .begun(format!("a{n}"));
        }
        assert!(BEGUN.hold(one, |id| id != "a7", refused).is_ok());
    }

    #[test]
    fn one_being_begun_counts_until_it_is_let_go() {
        static BEGUN: Begun = Begun::new();
        let one = Caller::of("203.0.113.9".parse().unwrap());
        let holds: Vec<Hold> = (0..AT_ONCE)
            .map(|_| BEGUN.hold(one, |_| true, refused).unwrap())
            .collect();
        assert!(BEGUN.hold(one, |_| true, refused).is_err());
        drop(holds);
        assert!(BEGUN.hold(one, |_| true, refused).is_ok());
    }

    #[test]
    fn an_ipv6_64_is_one_caller_and_a_mapped_ipv4_is_its_ipv4() {
        let a = Caller::of("2001:db8:1:2:aaaa::1".parse().unwrap());
        let b = Caller::of("2001:db8:1:2:bbbb::9".parse().unwrap());
        let c = Caller::of("2001:db8:1:3::1".parse().unwrap());
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_eq!(
            Caller::of("::ffff:203.0.113.9".parse().unwrap()),
            Caller::of("203.0.113.9".parse().unwrap())
        );
    }

    #[test]
    fn addresses_that_never_come_back_are_let_go() {
        static BEGUN: Begun = Begun::new();
        for n in 0..=KEPT_AT_MOST as u32 {
            let caller = Caller::of(IpAddr::V4(n.to_be_bytes().into()));
            BEGUN
                .hold(caller, |_| false, refused)
                .unwrap()
                .begun(format!("a{n}"));
        }
        let kept = BEGUN.by.lock().unwrap().as_ref().map_or(0, HashMap::len);
        assert!(kept <= 2, "{kept} kept");
    }

    /// A cluster of one control node (198.51.100.1), an ingress member
    /// (198.51.100.2) and a worker (198.51.100.3), all with the key "node".
    fn cluster() -> (
        [virtax_cluster::Control; 1],
        virtax_cluster::state::State,
        virtax_cluster::proof::Vouch,
    ) {
        use virtax_cluster::proto::{Ingress, Learner, Member, Worker, learner};
        let member = |kind| Member {
            node: Some(Learner { kind: Some(kind) }),
            ..Member::default()
        };
        let mut state = virtax_cluster::state::State::default();
        let Ok(_) =
            state.put::<virtax_cluster::state::Members>(member(learner::Kind::Ingress(Ingress {
                name: "i1".to_owned(),
                at: "198.51.100.2".to_owned(),
            })));
        let Ok(_) =
            state.put::<virtax_cluster::state::Members>(member(learner::Kind::Worker(Worker {
                name: "w1".to_owned(),
                at: "198.51.100.3".to_owned(),
            })));
        let controls = [virtax_cluster::Control {
            name: "ctl-0".to_owned().into(),
            at: "198.51.100.1".to_owned().into(),
        }];
        let key: virtax_cluster::configuration::NodeKey = toml::Value::String("node".to_owned())
            .try_into()
            .expect("a key");
        (controls, state, virtax_cluster::proof::Vouch::new(&key))
    }

    /// A call from `from` to 10.0.0.1:7400, naming `browser` with `said`,
    /// as carried to the console from `via`.
    fn asked(from: &str, browser: Option<(&str, Vec<u8>, &str)>) -> tonic::Request<()> {
        let mut request = tonic::Request::new(());
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: Some("10.0.0.1:7400".parse().expect("an address")),
                remote_addr: Some(from.parse().expect("an address")),
            });
        if let Some((browser, said, via)) = browser {
            use base64::Engine as _;
            let said = base64::engine::general_purpose::STANDARD_NO_PAD.encode(said);
            let metadata = request.metadata_mut();
            metadata.insert(BROWSER, browser.parse().expect("a header"));
            metadata.insert(BROWSER_VOUCH, said.parse().expect("a header"));
            metadata.insert(BROWSER_VIA, via.parse().expect("a header"));
        }
        request
    }

    #[test]
    fn a_caller_is_the_browser_an_ingress_node_vouched_for_through_a_console_beside_else_the_connection_s()
     {
        let (controls, state, vouch) = cluster();
        let nodes = Nodes {
            controls: &controls,
            state: &state,
        };
        let at = |text: &str| -> IpAddr { text.parse().expect("an address") };
        let browser = at("192.0.2.7");
        let said = vouch
            .of(
                &virtax_cluster::proof::Vouched::Browser(browser),
                std::time::SystemTime::now(),
            )
            .to_vec();
        let named = |via: &'static str| Some(("192.0.2.7", said.clone(), via));
        let caller =
            |from: &str, browser, carried| caller(&asked(from, browser), &vouch, carried, &nodes);

        assert_eq!(
            caller("203.0.113.9:1", None, true),
            Some(Caller::of(at("203.0.113.9")))
        );
        assert_eq!(caller("203.0.113.9:1", None, false), None, "below rules 14");
        assert_eq!(caller("198.51.100.1:1", None, true), None, "a control node");
        assert_eq!(
            caller("198.51.100.2:1", None, true),
            Some(Caller::of(at("198.51.100.2"))),
            "what an ingress node carries unbelieved"
        );
        // A console beside this node, on loopback, its own address or a control node's.
        for console in ["127.0.0.1:1", "10.0.0.1:1", "198.51.100.1:1"] {
            for carried in [true, false] {
                assert_eq!(
                    caller(console, named("198.51.100.2"), carried),
                    Some(Caller::of(browser)),
                    "{console}"
                );
            }
        }
        // A worker holds the key too: its own vouch names nobody. Calling
        // directly it is counted as its own. A browser not believed is
        // counted under the ingress node that carried it to the console, or,
        // when no ingress node did, under the call's own peer, whatever via
        // it names: nobody beside this node spends another's count.
        assert_eq!(
            caller("198.51.100.3:1", named("198.51.100.2"), true),
            Some(Caller::of(at("198.51.100.3"))),
            "a browser named by a worker calling directly"
        );
        assert_eq!(
            caller("127.0.0.1:1", named("198.51.100.3"), true),
            Some(Caller::of(at("127.0.0.1"))),
            "a browser a worker carried to the console"
        );
        assert_eq!(
            caller(
                "127.0.0.1:1",
                Some(("192.0.2.8", said.clone(), "198.51.100.2")),
                true
            ),
            Some(Caller::of(at("198.51.100.2"))),
            "a vouch for another browser names none"
        );
        assert_eq!(
            caller(
                "127.0.0.1:1",
                Some(("192.0.2.7", vec![0; 40], "198.51.100.2")),
                true
            ),
            Some(Caller::of(at("198.51.100.2"))),
            "a vouch no node made"
        );
    }

    #[test]
    fn a_header_is_believed_only_from_a_control_or_an_ingress_node_and_dropped_from_any_other() {
        let (controls, state, vouch) = cluster();
        let nodes = Nodes {
            controls: &controls,
            state: &state,
        };
        let named = |from: &str| virtax_program::carried::Named {
            caller: "203.0.113.9:50000".parse().expect("an address"),
            called: "198.51.100.10:443".parse().expect("an address"),
            from: from.parse().expect("an address"),
            to: "198.51.100.1:7400".parse().expect("an address"),
        };
        let said = |named: &virtax_program::carried::Named| {
            vouch.of(
                &virtax_cluster::proof::Vouched::Carried {
                    caller: named.caller,
                    called: named.called,
                    from: named.from,
                    to: named.to,
                },
                std::time::SystemTime::now(),
            )
        };
        for (from, believed) in [
            ("198.51.100.2:41000", true),
            ("198.51.100.1:41000", true),
            ("198.51.100.3:41000", false),
            ("203.0.113.5:41000", false),
        ] {
            let named = named(from);
            assert_eq!(
                judge_carried(&nodes, &vouch, &named, Some(&said(&named))),
                believed,
                "{from}: the worker's own vouch is the key's as much as an ingress node's"
            );
        }
        let named = named("198.51.100.2:41000");
        assert!(
            !judge_carried(&nodes, &vouch, &named, None),
            "an ingress node's header with no vouch"
        );
        let mut wrong = said(&named);
        wrong[20] ^= 1;
        assert!(
            !judge_carried(&nodes, &vouch, &named, Some(&wrong)),
            "an ingress node's header whose vouch fails"
        );
    }

    #[test]
    fn a_control_or_an_ingress_node_asks_for_others_and_a_worker_never() {
        let (controls, state, _) = cluster();
        let nodes = Nodes {
            controls: &controls,
            state: &state,
        };
        let asks = |at: &str| nodes.asks_for_others(at.parse().expect("an address"));
        assert!(asks("198.51.100.1"), "a control node");
        assert!(asks("198.51.100.2"), "an ingress node");
        assert!(asks("::ffff:198.51.100.2"), "an ingress node, mapped");
        assert!(
            !asks("198.51.100.3"),
            "a worker, whose machines call as anyone does"
        );
        assert!(!asks("203.0.113.9"), "anyone else");
    }

    #[test]
    fn a_node_at_a_name_is_known_by_the_lowest_address_its_name_last_resolved_to() {
        use virtax_cluster::proto::{Ingress, Learner, Member, learner};
        let mut state = virtax_cluster::state::State::default();
        let Ok(_) = state.put::<virtax_cluster::state::Members>(Member {
            node: Some(Learner {
                kind: Some(learner::Kind::Ingress(Ingress {
                    name: "i2".to_owned(),
                    at: "ingress-2.cluster.test".to_owned(),
                })),
            }),
            ..Member::default()
        });
        let controls = [virtax_cluster::Control {
            name: "ctl-1".to_owned().into(),
            at: "control-1.cluster.test".to_owned().into(),
        }];
        let nodes = Nodes {
            controls: &controls,
            state: &state,
        };
        let at = |text: &str| -> IpAddr { text.parse().expect("an address") };
        assert!(!nodes.ingress(at("198.51.100.20")), "not resolved yet");
        known_as("ingress-2.cluster.test", at("198.51.100.20"));
        known_as("control-1.cluster.test", at("198.51.100.21"));
        assert!(nodes.ingress(at("198.51.100.20")));
        assert!(nodes.control(at("198.51.100.21")));
        assert!(!nodes.ingress(at("198.51.100.21")));
    }

    #[test]
    fn a_name_that_fails_two_rounds_running_is_let_go() {
        let at = |text: &str| -> IpAddr { text.parse().expect("an address") };
        let (mut known, mut failed) = (HashMap::new(), HashMap::new());
        let name = || "control-1.cluster.test".to_owned();
        resolved(
            &mut known,
            &mut failed,
            vec![(name(), Some(at("198.51.100.21")))],
        );
        resolved(&mut known, &mut failed, vec![(name(), None)]);
        assert_eq!(
            known.get(&name()),
            Some(&at("198.51.100.21")),
            "one round failed"
        );
        resolved(
            &mut known,
            &mut failed,
            vec![(name(), Some(at("198.51.100.22")))],
        );
        resolved(&mut known, &mut failed, vec![(name(), None)]);
        assert_eq!(
            known.get(&name()),
            Some(&at("198.51.100.22")),
            "a failure after one that resolved"
        );
        resolved(&mut known, &mut failed, vec![(name(), None)]);
        assert_eq!(known.get(&name()), None, "two rounds running");
        resolved(
            &mut known,
            &mut failed,
            vec![(name(), Some(at("198.51.100.23")))],
        );
        resolved(&mut known, &mut failed, Vec::new());
        assert!(
            known.is_empty() && failed.is_empty(),
            "a name no longer asked for"
        );
    }

    /// One the cluster was never asked to take, or refused, counts no more
    /// once its caller goes: nothing of it is held.
    #[test]
    fn one_not_proposed_counts_no_more_once_its_caller_goes() {
        static BEGUN: Begun = Begun::new();
        let one = Caller::of("203.0.113.19".parse().unwrap());
        for n in 0..AT_ONCE {
            let mut hold = BEGUN.hold(one, |_| false, refused).unwrap();
            hold.proposing(&format!("a{n}"));
            hold.not_proposed();
            drop(hold);
        }
        assert!(
            BEGUN.hold(one, |_| false, refused).is_ok(),
            "the 33rd, none of the 32 having been proposed"
        );
    }

    /// One proposed whose caller went before the cluster answered counts all
    /// the same, while the cluster holds it or for a while before it does.
    #[test]
    fn one_whose_caller_went_while_proposed_still_counts() {
        static BEGUN: Begun = Begun::new();
        let one = Caller::of("203.0.113.9".parse().unwrap());
        for n in 0..AT_ONCE {
            let mut hold = BEGUN.hold(one, |_| false, refused).unwrap();
            hold.proposing(&format!("a{n}"));
            drop(hold);
        }
        assert!(
            BEGUN.hold(one, |_| false, refused).is_err(),
            "the 33rd, while none of the 32 is held yet"
        );
        assert!(
            BEGUN.hold(one, |id| id != "a0", refused).is_err(),
            "those held count, and the rest for a while"
        );
        let other = Caller::of("203.0.113.10".parse().unwrap());
        assert!(BEGUN.hold(other, |_| false, refused).is_ok());
    }
}
