mod interfaces;
mod netlink;

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::net::Ipv4Addr;
use std::path::Path;
use std::time::{Duration, Instant};

use virtax_init_proto::init::NetSettings;

use interfaces::Net;
pub use interfaces::loopback;
use netlink::{Netlink, Present, Rule, Table};

pub type Mac = [u8; 6];

/// The first of the tables init gives the machine's later nets: a later net's
/// table is this plus its interface's index, a range no program takes by
/// habit. Its rule is at this priority, before the main table's.
const TABLES: u32 = 0x7600_0000;
const RULES: u32 = 1000;

fn table_of(index: u32) -> u32 {
    TABLES.saturating_add(index)
}

impl Known {
    /// A `Known` that takes the interfaces of `drivers` as the machine's own
    /// nets and waits `patience` for one to come: for tests, where the nets
    /// are veths or taps.
    #[cfg(test)]
    fn taking(drivers: &'static [&'static str], patience: Duration) -> Self {
        Self {
            drivers,
            patience,
            ..Self::default()
        }
    }

    /// Whether `error`, from [`Known::set`], is a net with no interface in
    /// the machine: its device has not come within the patience.
    pub fn superseded(error: &Unset) -> bool {
        matches!(error, Unset::Superseded)
    }

    pub fn no_interface(error: &Unset) -> Option<&str> {
        match error {
            Unset::NoInterface(net) => Some(net),
            _ => None,
        }
    }
}

pub fn mac(address: Ipv4Addr) -> Mac {
    let [a, b, c, d] = address.octets();
    [0x02, 0x00, a, b, c, d]
}

/// The address a hardware address follows from, when it is one [`mac`]
/// gives.
fn address_of(mac: Mac) -> Option<Ipv4Addr> {
    let [first, second, a, b, c, d] = mac;
    (first == 0x02 && second == 0x00).then(|| Ipv4Addr::new(a, b, c, d))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted {
    pub net: String,
    pub address: Ipv4Addr,
    pub gateway: Ipv4Addr,
    pub largest: u32,
    pub servers: Vec<String>,
    pub routes: Vec<(Ipv4Addr, u8)>,
    /// The net's address at the point the machine was carried on from,
    /// which its device's hardware address follows from until init sets it;
    /// none when not told (no point of another machine, a worker before).
    pub former: Option<Ipv4Addr>,
}

impl Wanted {
    /// The settings this was read from.
    fn settings(&self) -> NetSettings {
        NetSettings {
            net: self.net.clone(),
            address: self.address.to_string(),
            gateway: self.gateway.to_string(),
            largest: self.largest,
            name_servers: self.servers.clone(),
            routes: self
                .routes
                .iter()
                .map(|(address, prefix)| format!("{address}/{prefix}"))
                .collect(),
            former: self
                .former
                .map(|former| former.to_string())
                .unwrap_or_default(),
        }
    }

    /// Whether `other` needs the interface set anew: all but the routes,
    /// which are set without taking the interface down.
    fn same_link(&self, other: &Self) -> bool {
        (
            &self.net,
            self.address,
            self.gateway,
            self.largest,
            &self.servers,
        ) == (
            &other.net,
            other.address,
            other.gateway,
            other.largest,
            &other.servers,
        )
    }
}

fn block(text: &str) -> Option<(Ipv4Addr, u8)> {
    let (address, prefix) = text.split_once('/').unwrap_or((text, "32"));
    let prefix: u8 = prefix.parse().ok().filter(|prefix| *prefix <= 32)?;
    Some((address.parse().ok()?, prefix))
}

#[derive(Debug, thiserror::Error)]
pub enum Unset {
    #[error("the net {net} has the address {address}, which is not an IPv4 address")]
    Address { net: String, address: String },
    #[error("the net {net} has the gateway {gateway}, which is not an IPv4 address")]
    Gateway { net: String, gateway: String },
    #[error("the net {net} is the way to {route}, which is not an IPv4 block")]
    Route { net: String, route: String },
    #[error("a newer telling came before the nets were set")]
    Superseded,
    #[error("the machine has no interface for the net {0}")]
    NoInterface(String),
    #[error("cannot set the net {net}: {error}")]
    Io { net: String, error: io::Error },
    #[error("cannot set the rules of the machine's later nets: {0}")]
    Rules(io::Error),
    #[error(transparent)]
    Listing(io::Error),
}

impl TryFrom<&NetSettings> for Wanted {
    type Error = Unset;

    fn try_from(settings: &NetSettings) -> Result<Self, Unset> {
        Ok(Self {
            net: settings.net.clone(),
            address: settings.address.parse().map_err(|_| Unset::Address {
                net: settings.net.clone(),
                address: settings.address.clone(),
            })?,
            gateway: settings.gateway.parse().map_err(|_| Unset::Gateway {
                net: settings.net.clone(),
                gateway: settings.gateway.clone(),
            })?,
            largest: settings.largest,
            servers: settings.name_servers.clone(),
            former: settings.former.parse().ok(),
            routes: settings
                .routes
                .iter()
                .map(|route| {
                    block(route).ok_or_else(|| Unset::Route {
                        net: settings.net.clone(),
                        route: route.clone(),
                    })
                })
                .collect::<Result<_, _>>()?,
        })
    }
}

/// The drivers of the machine's own nets: the vmm's are virtio nets. Init
/// sets a net only on one of these, never on an interface the kernel made by
/// itself (bond0, ifb0, tunl0, sit0, dummy0) or the machine made.
const OURS: &[&str] = &["virtio_net"];

/// How long a net with no interface waits for its device: a net plugged into
/// a running machine is told to init as soon as the vmm has it, and the
/// machine's kernel may find the device later, slowly where hot-plug is slow
/// (a host itself in a virtual machine).
const PATIENCE: Duration = Duration::from_secs(10);
const LOOK_AGAIN: Duration = Duration::from_millis(50);

#[derive(Debug, Clone)]
pub struct Known {
    interfaces: BTreeMap<String, u32>,
    set: BTreeMap<String, Wanted>,
    /// The machine's first net: everything goes through it that no later net
    /// is the way to. It stays the first while the machine has it.
    first: Option<String>,
    /// The masters of the nets whose interfaces the machine made ports of
    /// its own: init's routes for such a net go out through its master,
    /// which outlives the port, so they are dropped when the net goes.
    masters: BTreeMap<String, u32>,
    drivers: &'static [&'static str],
    patience: Duration,
}

#[cfg(test)]
impl Known {
    /// For a test: init knows `net` as the interface `index`.
    pub(crate) fn remember(&mut self, net: &str, index: u32) {
        self.interfaces.insert(net.to_owned(), index);
    }

    /// For a test: the interface init knows `net` as.
    pub(crate) fn interface_of(&self, net: &str) -> Option<u32> {
        self.interfaces.get(net).copied()
    }
}

impl Known {
    /// What init knows of the nets, for the next library (a replace): each
    /// net's interface, what was set of it, the first net, the masters.
    pub fn handed(&self) -> crate::handoff::Nets {
        let pairs = |map: &BTreeMap<String, u32>| {
            map.iter()
                .map(|(net, index)| crate::handoff::NetIndex {
                    net: net.clone(),
                    index: *index,
                })
                .collect()
        };
        // Every field is named: one added is handed, or said here not to be.
        let Self {
            interfaces,
            set,
            first,
            masters,
            drivers: _,
            patience: _,
        } = self;
        crate::handoff::Nets {
            interfaces: pairs(interfaces),
            set: set.values().map(Wanted::settings).collect(),
            first: first.clone(),
            masters: pairs(masters),
        }
    }

    /// What the library before knew of the nets, as it handed it: none from
    /// a library that handed nothing of them.
    /// What the library before knew of the nets: as it handed them, or,
    /// from a library that handed nothing of them, rebuilt from the nets it
    /// was told (`begun`): each net's interface is the one whose hardware
    /// address follows from the net's address, which the library before gave
    /// it when it set it. Exact, and kept through a hibernation with this
    /// library's memory, so that a begin told no former address after it (a
    /// wake) still finds every net where it is.
    pub fn taken_or_rebuilt(nets: Option<crate::handoff::Nets>, begun: &[NetSettings]) -> Self {
        match nets {
            Some(nets) => Self::taken(Some(nets)),
            None => {
                let mut known = Self::default();
                known.rebuild(begun);
                known
            }
        }
    }

    /// Learns, from the nets `told` the library before set, which of the
    /// machine's interfaces each is: the one whose hardware address follows
    /// from its address. A net none is found for stays unknown.
    pub fn rebuild(&mut self, told: &[NetSettings]) {
        let Ok(found) = interfaces(self.drivers) else {
            return;
        };
        for wanted in told
            .iter()
            .filter_map(|settings| Wanted::try_from(settings).ok())
        {
            let interface = found.iter().find(|interface| {
                interface.ours
                    && interface.mac == mac(wanted.address)
                    && !self
                        .interfaces
                        .values()
                        .any(|index| *index == interface.index)
            });
            // The first net told is the first, found or not, as the library
            // before took it.
            if self.first.is_none() {
                self.first = Some(wanted.net.clone());
            }
            if let Some(interface) = interface {
                self.interfaces.insert(wanted.net.clone(), interface.index);
                self.set.insert(wanted.net.clone(), wanted);
            }
        }
    }

    pub fn taken(nets: Option<crate::handoff::Nets>) -> Self {
        let Some(nets) = nets else {
            return Self::default();
        };
        let pairs = |list: Vec<crate::handoff::NetIndex>| {
            list.into_iter()
                .map(|pair| (pair.net, pair.index))
                .collect::<BTreeMap<_, _>>()
        };
        Self {
            interfaces: pairs(nets.interfaces),
            set: nets
                .set
                .iter()
                .filter_map(|settings| Wanted::try_from(settings).ok())
                .map(|wanted| (wanted.net.clone(), wanted))
                .collect(),
            first: nets.first,
            masters: pairs(nets.masters),
            ..Self::default()
        }
    }
}

impl Default for Known {
    fn default() -> Self {
        Self {
            interfaces: BTreeMap::new(),
            set: BTreeMap::new(),
            first: None,
            masters: BTreeMap::new(),
            drivers: OURS,
            patience: PATIENCE,
        }
    }
}

/// Where a net's routes go: the first net's in the main table; a later net's
/// in a table of its own, which what is sent from its address is looked up
/// in, and the blocks it is the way to in the main table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    First,
    Later(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Interface {
    index: u32,
    name: String,
    mac: Mac,
    /// Whether it is one of the machine's own nets, by its driver.
    ours: bool,
    up: bool,
    /// Whether it is one of the machine's own nets, up, with the address its
    /// hardware address follows from: a net an init set before, whose
    /// address has changed since (a machine carried on from a point).
    carried: bool,
}

/// Takes off every address of another machine an interface still has while
/// init waits for a net's device: the device of a net told with a former
/// address (its hardware address follows from it), still carrying it, which
/// is no net's address now. Nothing else is touched: no interface a net was
/// not told for, no address a worker did not name.
fn another_machines_taken_off(found: &[Interface], wanted: &[Wanted]) {
    let Ok(mut netlink) = Netlink::open() else {
        return;
    };
    for interface in found.iter().filter(|interface| interface.carried) {
        let Some(own) = address_of(interface.mac) else {
            continue;
        };
        if wanted.iter().any(|net| net.address == own)
            || !wanted.iter().any(|net| net.former == Some(own))
        {
            continue;
        }
        let Ok(addresses) = netlink.addresses(interface.index) else {
            continue;
        };
        for (address, prefix) in addresses.into_iter().filter(|(address, _)| *address == own) {
            match netlink.forget(interface.index, address, prefix) {
                Ok(()) => {
                    tracing::info!(interface = %interface.name, %address, "an address of another machine is taken off while its net waits")
                }
                Err(error) => {
                    tracing::warn!(interface = %interface.name, %address, %error, "cannot take off an address of another machine")
                }
            }
        }
    }
}

/// The interface of each net: the one it was set on before, else the one
/// whose hardware address follows from its address, else the one whose
/// hardware address follows from the address it had at the point the machine
/// was carried on from (`former`, as the worker tells it): exactly, by its
/// device, under an init that knows nothing of the nets (one given an older
/// library's hand-off, or a point of one). Once `late`, a net still
/// without one takes, by order, one of the machine's nets not taken that is
/// up or came while init waited (`before` lists those there when it began):
/// for a net whose address changed (a machine carried on from a point) under
/// an init that did not set it before, which therefore waits the whole
/// patience (10 s) first; never one there before and down, as a net being
/// taken away is. Only the machine's own nets are ever taken; a net none of
/// them is for yet has no interface.
fn choose(
    known: &BTreeMap<String, u32>,
    wanted: &[Wanted],
    interfaces: &[Interface],
    late: bool,
    before: &[u32],
) -> Result<Vec<(Wanted, Interface)>, Unset> {
    let ours: Vec<&Interface> = interfaces
        .iter()
        .filter(|interface| interface.ours)
        .collect();
    let mut claimed: Vec<u32> = Vec::new();
    let mut chosen: Vec<(usize, Interface)> = Vec::new();
    // Every net set before keeps its interface first, wherever it is in the
    // telling; then a net takes the one its hardware address is on, unless a
    // net kept it: no interface is ever given to two nets.
    for (at, net) in wanted.iter().enumerate() {
        let remembered = known.get(&net.net).and_then(|index| {
            ours.iter()
                .find(|interface| interface.index == *index && !claimed.contains(index))
        });
        if let Some(interface) = remembered {
            claimed.push(interface.index);
            chosen.push((at, (*interface).clone()));
        }
    }
    for (at, net) in wanted.iter().enumerate() {
        if chosen.iter().any(|(chosen, _)| *chosen == at) {
            continue;
        }
        let matching = ours.iter().find(|interface| {
            interface.mac == mac(net.address) && !claimed.contains(&interface.index)
        });
        if let Some(interface) = matching {
            claimed.push(interface.index);
            chosen.push((at, (*interface).clone()));
        }
    }
    for (at, net) in wanted.iter().enumerate() {
        if chosen.iter().any(|(chosen, _)| *chosen == at) {
            continue;
        }
        let Some(former) = net.former else {
            continue;
        };
        let device = ours
            .iter()
            .find(|interface| interface.mac == mac(former) && !claimed.contains(&interface.index));
        if let Some(interface) = device {
            claimed.push(interface.index);
            chosen.push((at, (*interface).clone()));
        }
    }
    // By order only where nothing better can be told and order is all there
    // is: a worker before, which tells no former address, one net left, and
    // one of the machine's nets an init set before under an address since
    // changed. A worker that tells former addresses is never second-guessed:
    // a carried device no told net names is another net's.
    let unmatched: Vec<usize> = (0..wanted.len())
        .filter(|at| !chosen.iter().any(|(chosen, _)| chosen == at))
        .collect();
    let carried: Vec<&Interface> = ours
        .iter()
        .filter(|interface| interface.carried && !claimed.contains(&interface.index))
        .copied()
        .collect();
    if let ([at], [interface]) = (unmatched.as_slice(), carried.as_slice())
        && wanted.iter().all(|net| net.former.is_none())
    {
        claimed.push(interface.index);
        chosen.push((*at, (*interface).clone()));
    }
    for (at, net) in wanted.iter().enumerate() {
        if chosen.iter().any(|(chosen, _)| *chosen == at) {
            continue;
        }
        let interface = ours
            .iter()
            .find(|interface| {
                late && !claimed.contains(&interface.index)
                    && (interface.up || !before.contains(&interface.index))
            })
            .ok_or_else(|| Unset::NoInterface(net.net.clone()))?;
        claimed.push(interface.index);
        chosen.push((at, (*interface).clone()));
    }
    chosen.sort_by_key(|(at, _)| *at);
    Ok(chosen
        .into_iter()
        .map(|(at, interface)| (wanted[at].clone(), interface))
        .collect())
}

fn interfaces(drivers: &[&str]) -> io::Result<Vec<Interface>> {
    let mut found: Vec<Interface> = interfaces::nets()?
        .into_iter()
        .map(|net: Net| {
            let ours =
                interfaces::driver(&net).is_ok_and(|driver| drivers.contains(&driver.as_str()));
            let mac = match interfaces::hardware(&net) {
                Ok(mac) => mac,
                Err(_) if !ours => [0; 6],
                Err(error) => return Err(error),
            };
            Ok(Interface {
                up: interfaces::is_up(&net).unwrap_or(false),
                index: net.index,
                name: net.name,
                mac,
                ours,
                carried: false,
            })
        })
        .collect::<io::Result<_>>()?;
    found.sort_by_key(|interface| interface.index);
    // Which of them carry the address their hardware address follows from:
    // none is said to when the addresses cannot be read.
    if let Ok(mut netlink) = Netlink::open() {
        for interface in found
            .iter_mut()
            .filter(|interface| interface.ours && interface.up)
        {
            interface.carried = address_of(interface.mac).is_some_and(|own| {
                netlink
                    .addresses(interface.index)
                    .is_ok_and(|addresses| addresses.iter().any(|(address, _)| *address == own))
            });
        }
    }
    Ok(found)
}

fn apply(
    netlink: &mut Netlink,
    net: &Wanted,
    interface: &Interface,
    was: Option<&Wanted>,
    way: Way,
) -> io::Result<()> {
    let index = interface.index;
    let addresses = netlink.addresses(index)?;
    let changed = interface.mac != mac(net.address)
        || addresses != [(net.address, 32)]
        || was.is_some_and(|was| !was.same_link(net));
    if changed {
        netlink.link(index, false)?;
        netlink.hardware(index, mac(net.address))?;
        if net.largest > 0 {
            netlink.largest(index, net.largest)?;
        }
        for (address, prefix) in addresses {
            netlink.forget(index, address, prefix)?;
        }
        netlink.alone(index, net.address)?;
    }
    netlink.link(index, true)?;
    route(netlink, net, was, index, way)
}

/// The routes of `net` out through the interface `out`: its own, or the
/// master the machine made it a port of, which holds the net's address then
/// and on which the gateway is found. A block it was the way to (`was`) and
/// is no longer goes from the main table: init's route there, out through
/// `out`, and no other.
fn route(
    netlink: &mut Netlink,
    net: &Wanted,
    was: Option<&Wanted>,
    out: u32,
    way: Way,
) -> io::Result<()> {
    match way {
        Way::First => {
            netlink.on_link(out, net.gateway, Table::Main)?;
            netlink.through(out, net.gateway, Table::Main)?;
        }
        Way::Later(table) => {
            let own = netlink.routes(Table::Own(table))?;
            if free(&own, (net.gateway, 32), &net.net) {
                netlink.on_link(out, net.gateway, Table::Own(table))?;
            }
            if free(&own, (Ipv4Addr::UNSPECIFIED, 0), &net.net) {
                netlink.through(out, net.gateway, Table::Own(table))?;
            }
            for gone in was
                .map(|was| was.routes.as_slice())
                .unwrap_or_default()
                .iter()
                .filter(|route| !net.routes.contains(route))
            {
                netlink.drop_route(Table::Main, *gone, out)?;
            }
            let main = netlink.routes(Table::Main)?;
            for route in &net.routes {
                if free(&main, *route, &net.net) {
                    netlink.toward(out, *route, net.gateway)?;
                }
            }
        }
    }
    Ok(())
}

/// Drops the routes init made for a net whose interface `index` was a port of
/// `master`: those of its table, and its blocks in the main table, out
/// through the master. The master outlives the port, so the kernel keeps
/// them when the port goes.
fn through_master_dropped(
    netlink: &mut Netlink,
    index: u32,
    master: u32,
    was: Option<&Wanted>,
) -> io::Result<()> {
    let table = Table::Own(table_of(index));
    for present in netlink.routes(table)? {
        if present.by_init {
            match netlink.drop_route(table, present.to, master) {
                Err(error) if error.raw_os_error() == Some(libc::ENODEV) => return Ok(()),
                done => done?,
            }
        }
    }
    for route in was.map(|net| net.routes.as_slice()).unwrap_or_default() {
        match netlink.drop_route(Table::Main, *route, master) {
            Err(error) if error.raw_os_error() == Some(libc::ENODEV) => return Ok(()),
            done => done?,
        }
    }
    Ok(())
}

/// Whether init may put its route to `to` where `present` are: when there is
/// none there, or the one there is init's. A route the machine made is left
/// as it is.
fn free(present: &[Present], to: (Ipv4Addr, u8), net: &str) -> bool {
    let theirs = present.iter().any(|route| route.to == to && !route.by_init);
    if theirs {
        let (address, prefix) = to;
        tracing::warn!(%net, to = %format!("{address}/{prefix}"), "the machine has a route of its own there; init leaves it");
    }
    !theirs
}

/// Takes back what 0.1.16 could set on an interface that is not one of the
/// machine's nets, when a plugged net's device came late: bond0, which the
/// kernel makes by itself, given the net's hardware address and address
/// while the net's own device got neither address nor link. Only such an
/// interface is touched: one made over no other device and no device's
/// master (a VLAN, an ipvlan, a bond or a bridge of the machine's own over
/// its nets is left as it is, though it shares a net's hardware address and
/// may hold its address), which holds both a net's hardware address and its
/// address while that net's own device does not hold the address. It loses
/// the address and is taken down.
fn heal(
    netlink: &mut Netlink,
    found: &[Interface],
    chosen: &[(Wanted, Interface)],
) -> Result<(), Unset> {
    let strays: Vec<&Interface> = found.iter().filter(|interface| !interface.ours).collect();
    if strays.is_empty() {
        return Ok(());
    }
    let links = netlink.links().map_err(Unset::Listing)?;
    for stray in strays {
        let alone = links
            .iter()
            .any(|link| link.index == stray.index && link.over.is_none())
            && !links.iter().any(|link| link.master == Some(stray.index));
        let Some((net, device)) = chosen
            .iter()
            .find(|(net, _)| stray.mac == mac(net.address))
            .filter(|_| alone)
        else {
            continue;
        };
        let healed = (|| {
            let holds = |netlink: &mut Netlink, index: u32| {
                netlink.addresses(index).map(|addresses| {
                    addresses
                        .into_iter()
                        .find(|(address, _)| *address == net.address)
                })
            };
            let Some((address, prefix)) = holds(netlink, stray.index)? else {
                return Ok(false);
            };
            if holds(netlink, device.index)?.is_some() {
                return Ok(false);
            }
            netlink.forget(stray.index, address, prefix)?;
            netlink.link(stray.index, false)?;
            Ok::<_, io::Error>(true)
        })();
        match healed {
            Ok(true) => {
                tracing::warn!(interface = %stray.name, net = %net.net, device = %device.name, "an interface the kernel made had the net's hardware address and address, as 0.1.16 left a net whose device came late; init takes the address back and the interface down");
            }
            Ok(false) => {}
            Err(error) => {
                return Err(Unset::Io {
                    net: net.net.clone(),
                    error,
                });
            }
        }
    }
    Ok(())
}

/// Leaves init's rules as `wanted`: every rule init made, known by its mark,
/// that is not wanted is dropped, and every wanted one not there is made.
/// The machine's own rules are never listed, so never touched.
fn settle_rules(netlink: &mut Netlink, wanted: &[Rule]) -> io::Result<()> {
    let found = netlink.rules()?;
    for rule in &found {
        if !wanted.contains(rule) {
            netlink.drop_rule(*rule)?;
        }
    }
    for rule in wanted {
        if !found.contains(rule) {
            netlink.make_rule(*rule)?;
        }
    }
    Ok(())
}

impl Known {
    fn forget_gone(&mut self, settings: &[NetSettings]) -> Result<(), Unset> {
        let gone: Vec<String> = self
            .set
            .keys()
            .filter(|net| !settings.iter().any(|wanted| &wanted.net == *net))
            .cloned()
            .collect();
        if gone.is_empty() {
            return Ok(());
        }
        let mut netlink = Netlink::open().map_err(Unset::Listing)?;
        let staying: Vec<Rule> = self
            .set
            .values()
            .filter(|net| !gone.contains(&net.net))
            .filter(|net| self.first.as_ref() != Some(&net.net))
            .filter_map(|net| {
                let index = *self.interfaces.get(&net.net)?;
                Some(Rule {
                    from: net.address,
                    table: table_of(index),
                    priority: RULES,
                })
            })
            .collect();
        for net in gone {
            if self.first.as_ref() == Some(&net) {
                self.first = None;
            }
            let was = self.set.remove(&net);
            let Some(index) = self.interfaces.remove(&net) else {
                continue;
            };
            if let Some(master) = self.masters.remove(&net) {
                through_master_dropped(&mut netlink, index, master, was.as_ref()).map_err(
                    |error| Unset::Io {
                        net: net.clone(),
                        error,
                    },
                )?;
            }
            let forgotten = (|| {
                for (address, prefix) in netlink.addresses(index)? {
                    netlink.forget(index, address, prefix)?;
                }
                netlink.link(index, false)
            })();
            match forgotten {
                Ok(()) => tracing::info!(%net, "the net is gone and forgotten"),
                Err(error) if error.raw_os_error() == Some(libc::ENODEV) => {
                    tracing::info!(%net, "the net is gone with its interface");
                }
                Err(error) => return Err(Unset::Io { net, error }),
            }
        }
        settle_rules(&mut netlink, &staying).map_err(Unset::Rules)
    }

    #[cfg(test)]
    pub fn set(&mut self, settings: &[NetSettings]) -> Result<(), Unset> {
        self.set_unless(settings, &|| false)
    }

    /// Sets the nets as `settings` say, unless `newer` says a newer telling
    /// has come while a net waits for its device: then nothing is set, for
    /// that telling says the whole truth and this one no longer does.
    pub fn set_unless(
        &mut self,
        settings: &[NetSettings],
        newer: &dyn Fn() -> bool,
    ) -> Result<(), Unset> {
        self.forget_gone(settings)?;
        if settings.is_empty() {
            return Ok(());
        }
        let wanted = settings
            .iter()
            .map(Wanted::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let started = Instant::now();
        let mut waited = false;
        let mut before: Option<Vec<u32>> = None;
        let (found, chosen) = loop {
            let found = interfaces(self.drivers).map_err(Unset::Listing)?;
            let before = before
                .get_or_insert_with(|| found.iter().map(|interface| interface.index).collect());
            let late = started.elapsed() >= self.patience;
            // Before every look, the one that takes a card by order once the
            // patience is over among them: a newer telling says the whole
            // truth, and this one sets nothing more.
            if newer() {
                return Err(Unset::Superseded);
            }
            match choose(&self.interfaces, &wanted, &found, late, before) {
                Ok(chosen) => break (found, chosen),
                Err(Unset::NoInterface(_)) if newer() => return Err(Unset::Superseded),
                Err(Unset::NoInterface(net)) if !late => {
                    if !waited {
                        tracing::info!(%net, "the net has no interface in the machine yet; waiting for its device");
                        waited = true;
                        another_machines_taken_off(&found, &wanted);
                    }
                    std::thread::sleep(LOOK_AGAIN);
                }
                Err(unset) => return Err(unset),
            }
        };
        let Some(first) = self
            .first
            .clone()
            .filter(|first| wanted.iter().any(|net| &net.net == first))
            .or_else(|| wanted.first().map(|net| net.net.clone()))
        else {
            return Ok(());
        };
        let mut netlink = Netlink::open().map_err(Unset::Listing)?;
        heal(&mut netlink, &found, &chosen)?;
        let links = netlink.links().map_err(Unset::Listing)?;
        let mut rules = Vec::new();
        for (net, interface) in chosen {
            let way = if net.net == first {
                Way::First
            } else {
                Way::Later(table_of(interface.index))
            };
            // A net's interface the machine made a port of its own bond or
            // bridge is the machine's to set: it moved the net's address to
            // the master, and taking the port down or giving it the address
            // again would cut what runs over it. A later net keeps its table
            // and its rule, its routes going out through the master, so that
            // what answers something that came in on it still leaves by it;
            // the machine's first net, whose routes are the main table's, is
            // then the machine's to route as well.
            let master = links
                .iter()
                .find(|link| link.index == interface.index)
                .and_then(|link| link.master);
            if let Some(before) = self
                .masters
                .get(&net.net)
                .copied()
                .filter(|before| Some(*before) != master)
            {
                // A port let go since, or given another master: what init
                // routed through the master before goes, and is set anew.
                through_master_dropped(
                    &mut netlink,
                    interface.index,
                    before,
                    self.set.get(&net.net),
                )
                .map_err(|error| Unset::Io {
                    net: net.net.clone(),
                    error,
                })?;
                self.masters.remove(&net.net);
            }
            if let Some(master) = master {
                tracing::info!(net = %net.net, interface = %interface.name, master, "the net's interface is a port of the machine's own; init leaves it as the machine set it");
                self.masters.insert(net.net.clone(), master);
                if let Way::Later(table) = way {
                    route(&mut netlink, &net, self.set.get(&net.net), master, way).map_err(
                        |error| Unset::Io {
                            net: net.net.clone(),
                            error,
                        },
                    )?;
                    rules.push(Rule {
                        from: net.address,
                        table,
                        priority: RULES,
                    });
                }
                self.interfaces.insert(net.net.clone(), interface.index);
                self.set.insert(net.net.clone(), net);
                continue;
            }
            apply(&mut netlink, &net, &interface, self.set.get(&net.net), way).map_err(
                |error| Unset::Io {
                    net: net.net.clone(),
                    error,
                },
            )?;
            if let Way::Later(table) = way {
                rules.push(Rule {
                    from: net.address,
                    table,
                    priority: RULES,
                });
            }
            tracing::info!(net = %net.net, interface = %interface.name, address = %net.address, gateway = %net.gateway, first = (way == Way::First), "the net is set");
            self.interfaces.insert(net.net.clone(), interface.index);
            self.set.insert(net.net.clone(), net);
        }
        self.first = Some(first);
        settle_rules(&mut netlink, &rules).map_err(Unset::Rules)
    }

    fn resolver(&self) -> io::Result<Vec<u8>> {
        let mut servers: Vec<&str> = Vec::new();
        for server in self.set.values().flat_map(|net| net.servers.iter()) {
            if !servers.contains(&server.as_str()) {
                servers.push(server);
            }
        }
        let mut text = Vec::new();
        for server in servers {
            writeln!(text, "nameserver {server}")?;
        }
        Ok(text)
    }

    /// A local clone can move to an isolated network. Clear only the
    /// resolver we wrote on the old network, preserving any guest edits.
    pub fn clear_name_servers(&self, root: &Path) -> io::Result<()> {
        let old = self.resolver()?;
        let path = root.join("etc/resolv.conf");
        if !old.is_empty()
            && path
                .symlink_metadata()
                .is_ok_and(|m| m.is_file() && m.len() == old.len() as u64)
            && std::fs::read(&path)? == old
        {
            Self::write_resolver(root, &[])?;
        }
        Ok(())
    }

    pub fn name_servers(&self, root: &Path) -> io::Result<()> {
        let text = self.resolver()?;
        if text.is_empty() {
            return Ok(());
        }
        Self::write_resolver(root, &text)
    }

    fn write_resolver(root: &Path, text: &[u8]) -> io::Result<()> {
        let etc = root.join("etc");
        std::fs::create_dir_all(&etc)?;
        let staged = etc.join(".resolv.conf.virtax");
        std::fs::write(&staged, text)?;
        std::fs::rename(staged, etc.join("resolv.conf"))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn wanted(net: &str, address: &str) -> Wanted {
        Wanted {
            net: net.into(),
            address: address.parse().unwrap(),
            gateway: "10.64.0.1".parse().unwrap(),
            largest: 1500,
            servers: vec!["1.1.1.1".into()],
            routes: Vec::new(),
            former: None,
        }
    }

    fn interface(index: u32, name: &str, mac: Mac) -> Interface {
        Interface {
            index,
            name: name.into(),
            mac,
            ours: true,
            up: true,
            carried: false,
        }
    }

    /// The veth pairs of the tests that set nets by order are the machine's
    /// nets, taken at once.
    fn known() -> Known {
        Known::taking(&["veth"], Duration::ZERO)
    }

    fn passes_inside_a_namespace_of_its_own(test: &str) -> bool {
        let mut child =
            crate::off_the_host::command("unshare", &[crate::off_the_host::Namespace::Net])
                .args(["--map-root-user", "--net"])
                .arg(std::env::current_exe().expect("the test's own program"))
                .args(["--exact", test, "--ignored"])
                .stdout(std::process::Stdio::piped())
                .spawn()
                .expect("unshare runs");
        let mut said = String::new();
        std::io::Read::read_to_string(
            child.stdout.as_mut().expect("the child's output"),
            &mut said,
        )
        .expect("the child's output is read");
        let _ = child.wait();
        said.contains("test result: ok. 1 passed")
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by the_loopback_comes_up_in_a_namespace_of_its_own"]
    fn inside_the_loopback_is_up() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        loopback().expect("the loopback comes up");
        for at in ["127.0.0.1:0", "[::1]:0"] {
            let listener = std::net::TcpListener::bind(at).expect("the loopback has its address");
            std::net::TcpStream::connect(listener.local_addr().expect("an address"))
                .expect("the loopback answers");
        }
    }

    #[test]
    fn the_loopback_comes_up_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own("nets::tests::inside_the_loopback_is_up"),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    fn the_hardware_address_follows_from_the_address() {
        assert_eq!(mac("10.1.2.3".parse().unwrap()), [2, 0, 10, 1, 2, 3]);
    }

    #[test]
    fn a_net_is_found_by_its_hardware_address_then_by_order() {
        let interfaces = [
            interface(2, "eth0", [2, 0, 1, 1, 1, 1]),
            interface(3, "eth1", mac("10.64.0.9".parse().unwrap())),
        ];
        let chosen = choose(
            &BTreeMap::new(),
            &[wanted("a", "10.64.0.2"), wanted("b", "10.64.0.9")],
            &interfaces,
            true,
            &[],
        )
        .unwrap();
        assert_eq!(chosen[0].1.name, "eth0");
        assert_eq!(chosen[1].1.name, "eth1");
    }

    #[test]
    fn a_net_given_another_address_keeps_its_interface() {
        let interfaces = [
            interface(2, "eth0", mac("10.64.0.3".parse().unwrap())),
            interface(3, "eth1", [2, 0, 9, 9, 9, 9]),
        ];
        let known = BTreeMap::from([("a".to_owned(), 2)]);
        let chosen = choose(&known, &[wanted("a", "10.64.0.2")], &interfaces, false, &[]).unwrap();
        assert_eq!(chosen[0].1.name, "eth0");
    }

    /// A net keeps the interface it was set on, whichever comes first in the
    /// telling: another net given its old address (whose hardware address the
    /// interface still has) takes another, never the same.
    #[test]
    fn a_remembered_interface_is_never_taken_by_two_nets() {
        let interfaces = [
            interface(2, "eth0", mac("10.64.0.2".parse().unwrap())),
            interface(3, "eth1", [2, 0, 9, 9, 9, 9]),
        ];
        let known = BTreeMap::from([("a".to_owned(), 2)]);
        let chosen = choose(
            &known,
            &[wanted("b", "10.64.0.2"), wanted("a", "10.64.0.7")],
            &interfaces,
            true,
            &[],
        )
        .unwrap();
        let on = |net: &str| {
            chosen
                .iter()
                .find(|(wanted, _)| wanted.net == net)
                .map(|(_, interface)| interface.name.clone())
                .unwrap()
        };
        assert_eq!(on("a"), "eth0", "the net set on eth0 keeps it");
        assert_eq!(on("b"), "eth1", "the other takes another");
    }

    #[test]
    fn a_net_without_an_interface_is_refused() {
        let interfaces = [interface(2, "eth0", [2, 0, 1, 1, 1, 1])];
        let refused = choose(
            &BTreeMap::new(),
            &[wanted("a", "10.64.0.2"), wanted("b", "10.64.0.3")],
            &interfaces,
            true,
            &[],
        );
        assert!(matches!(refused, Err(Unset::NoInterface(net)) if net == "b"));
    }

    /// 0.1.16: a net plugged into a running machine before its device came
    /// took bond0, the first interface not taken. bond0 is not one of the
    /// machine's nets, whatever its hardware address, and a net whose device
    /// has not come has no interface: before the patience runs out, not even
    /// one of the machine's own by order.
    #[test]
    fn a_net_is_never_given_an_interface_that_is_not_one_of_the_machine_s_nets() {
        let side = "10.64.1.2".parse().unwrap();
        let bond = Interface {
            ours: false,
            ..interface(2, "bond0", mac(side))
        };
        let nets = [wanted("main", "10.64.0.2"), wanted("side", "10.64.1.2")];
        for late in [false, true] {
            let refused = choose(
                &BTreeMap::new(),
                &nets,
                &[
                    bond.clone(),
                    interface(3, "eth0", mac("10.64.0.2".parse().unwrap())),
                ],
                late,
                &[],
            );
            assert!(matches!(refused, Err(Unset::NoInterface(net)) if net == "side"));
        }
        let remembered = BTreeMap::from([("side".to_owned(), 2)]);
        let refused = choose(
            &remembered,
            &nets[1..],
            std::slice::from_ref(&bond),
            true,
            &[],
        );
        assert!(
            matches!(refused, Err(Unset::NoInterface(_))),
            "remembered on bond0"
        );

        let unmatched = [
            bond.clone(),
            interface(3, "eth0", mac("10.64.0.2".parse().unwrap())),
            interface(4, "eth1", [2, 0, 9, 9, 9, 9]),
        ];
        assert!(choose(&BTreeMap::new(), &nets, &unmatched, false, &[]).is_err());
        let chosen = choose(&BTreeMap::new(), &nets, &unmatched, true, &[]).unwrap();
        assert_eq!(
            chosen[1].1.name, "eth1",
            "by order, once late, and only among its nets"
        );
        let both = [bond, interface(4, "eth1", mac(side))];
        let chosen = choose(&BTreeMap::new(), &nets[1..], &both, false, &[]).unwrap();
        assert_eq!(
            chosen[0].1.name, "eth1",
            "bond0 with the same hardware address is not it"
        );
    }

    #[test]
    fn the_name_servers_of_every_net_are_written_once() {
        let root = tempfile::tempdir().unwrap();
        let mut known = known();
        known.set.insert("a".into(), wanted("a", "10.64.0.2"));
        let mut b = wanted("b", "10.64.0.3");
        b.servers = vec!["1.1.1.1".into(), "9.9.9.9".into()];
        known.set.insert("b".into(), b);
        known.name_servers(root.path()).unwrap();
        let written = std::fs::read_to_string(root.path().join("etc/resolv.conf")).unwrap();
        assert_eq!(written, "nameserver 1.1.1.1\nnameserver 9.9.9.9\n");
    }

    #[test]
    fn a_local_clone_losing_dns_clears_only_the_unmodified_resolver() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("etc/resolv.conf");
        let mut previous = known();
        previous.set.insert("a".into(), wanted("a", "10.64.0.2"));
        previous.name_servers(root.path())?;
        // As before, an ordinary begin with no servers leaves the file alone.
        known().name_servers(root.path())?;
        assert_eq!(std::fs::read_to_string(&path)?, "nameserver 1.1.1.1\n");
        previous.clear_name_servers(root.path())?;
        assert!(std::fs::read(&path)?.is_empty());
        std::fs::write(&path, "nameserver 8.8.8.8\n")?;
        previous.clear_name_servers(root.path())?;
        assert_eq!(std::fs::read_to_string(&path)?, "nameserver 8.8.8.8\n");
        Ok(())
    }

    fn settings(address: &str) -> NetSettings {
        NetSettings {
            net: "eth".into(),
            address: address.into(),
            gateway: "10.64.0.1".into(),
            largest: 1400,
            name_servers: vec!["1.1.1.1".into()],
            routes: Vec::new(),
            former: String::new(),
        }
    }

    fn shown(arguments: &[&str]) -> String {
        let output = std::process::Command::new("ip")
            .args(arguments)
            .output()
            .expect("ip runs");
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_is_set_and_changed_in_place_in_a_namespace_of_its_own"]
    fn inside_a_net_is_set_and_changed_in_place() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        let made = std::process::Command::new("ip")
            .args([
                "link", "add", "virtax0", "type", "veth", "peer", "name", "virtax1",
            ])
            .status()
            .expect("ip runs");
        assert!(made.success());
        // Up, as the devices of a running machine are: a net taken by order
        // never takes one there before and down.
        for name in ["virtax0", "virtax1"] {
            let up = std::process::Command::new("ip")
                .args(["link", "set", name, "up"])
                .status()
                .expect("ip runs");
            assert!(up.success());
        }
        let line = |mac: &str| {
            shown(&["-o", "link"])
                .lines()
                .find(|line| line.contains(mac))
                .map(str::to_owned)
                .unwrap_or_else(|| panic!("no interface has {mac}"))
        };
        let mut known = known();
        known.set(&[settings("10.64.0.3")]).expect("the net is set");
        let first = line("02:00:0a:40:00:03");
        assert!(
            first.contains("mtu 1400") && first.contains(",UP"),
            "{first}"
        );
        let name = first
            .split(':')
            .nth(1)
            .unwrap()
            .trim()
            .split('@')
            .next()
            .unwrap()
            .to_owned();
        let addresses = shown(&["-o", "-4", "addr", "show", &name]);
        assert!(addresses.contains("10.64.0.3/32"), "{addresses}");
        let routes = ip_routes(&[]);
        assert!(
            routes.contains(&format!(
                "default via 10.64.0.1 dev {name} proto static onlink"
            )),
            "{routes}"
        );
        assert!(
            routes.contains(&format!("10.64.0.1 dev {name}")),
            "{routes}"
        );

        known
            .set(&[settings("10.64.0.2")])
            .expect("the net is changed");
        let second = line("02:00:0a:40:00:02");
        assert!(
            second.contains(&format!(" {name}@")) && second.contains(",UP"),
            "{second}"
        );
        let addresses = shown(&["-o", "-4", "addr", "show", &name]);
        assert!(
            addresses.contains("10.64.0.2/32") && !addresses.contains("10.64.0.3"),
            "{addresses}"
        );
        let routes = ip_routes(&[]);
        assert!(
            routes.contains(&format!(
                "default via 10.64.0.1 dev {name} proto static onlink"
            )),
            "{routes}"
        );

        known
            .set(&[settings("10.64.0.2")])
            .expect("the same net again is fine");

        known.set(&[]).expect("a net that went is forgotten");
        let addresses = shown(&["-o", "-4", "addr", "show", &name]);
        assert!(!addresses.contains("10.64.0.2"), "{addresses}");
        let gone = shown(&["-o", "link", "show", &name]);
        assert!(!gone.contains(",UP"), "{gone}");
    }

    #[test]
    fn a_net_is_set_and_changed_in_place_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_is_set_and_changed_in_place"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    fn net(name: &str, address: &str, routes: &[&str]) -> NetSettings {
        NetSettings {
            net: name.into(),
            address: address.into(),
            gateway: "10.64.0.1".into(),
            largest: 1400,
            name_servers: vec!["10.64.0.1".into()],
            routes: routes.iter().map(|route| (*route).to_owned()).collect(),
            former: String::new(),
        }
    }

    /// `net` as told to a machine carried on from a point where it had
    /// `former`.
    fn carried_on(net: NetSettings, former: &str) -> NetSettings {
        NetSettings {
            former: former.into(),
            ..net
        }
    }

    fn main_net() -> NetSettings {
        net("main", "10.64.0.2", &[])
    }

    fn side_net() -> NetSettings {
        net("side", "10.64.1.2", &["10.200.0.0/16"])
    }

    /// Two interfaces, a veth pair, for the nets to be set on.
    fn two_interfaces() {
        let made = std::process::Command::new("ip")
            .args([
                "link", "add", "virtax0", "type", "veth", "peer", "name", "virtax1",
            ])
            .status()
            .expect("ip runs");
        assert!(made.success());
        // Up, as the devices of a running machine are: a net taken by order
        // never takes one there before and down.
        for name in ["virtax0", "virtax1"] {
            let up = std::process::Command::new("ip")
                .args(["link", "set", name, "up"])
                .status()
                .expect("ip runs");
            assert!(up.success());
        }
    }

    /// The interface the net with `address` was set on.
    fn interface_of(address: &str) -> String {
        let mac = mac(address.parse().unwrap())
            .map(|byte| format!("{byte:02x}"))
            .join(":");
        let line = shown(&["-o", "link"])
            .lines()
            .find(|line| line.contains(&mac))
            .map(str::to_owned)
            .unwrap_or_else(|| panic!("no interface has {mac}"));
        line.split(':')
            .nth(1)
            .unwrap()
            .trim()
            .split('@')
            .next()
            .unwrap()
            .to_owned()
    }

    fn table_of_interface(name: &str) -> String {
        let line = shown(&["-o", "link", "show", name]);
        let index = line.split(':').next().unwrap().trim();
        table_of(index.parse().unwrap()).to_string()
    }

    /// The main table, or `table` with arguments: what `ip route` shows,
    /// without the mark of a veth whose other end is down.
    fn ip_routes(table: &[&str]) -> String {
        shown(&[&["route"], table].concat()).replace(" linkdown", "")
    }

    /// The routes through the net on `name`: the main table's when it is the
    /// machine's only or first net, its own table's when it is a later one.
    fn through(name: &str) -> String {
        format!(
            "default via 10.64.0.1 dev {name} proto static onlink \n\
             10.64.0.1 dev {name} proto static scope link \n"
        )
    }

    /// The routes of a later net's own table, on `name`.
    fn later(name: &str) -> String {
        through(name).replace("proto static", "proto 118")
    }

    /// The routes of every table but the main one and the local one.
    fn other_tables() -> String {
        shown(&["-4", "route", "show", "table", "all"])
            .lines()
            .filter(|line| line.contains(" table ") && !line.contains(" table local"))
            .map(|line| format!("{line}\n"))
            .collect()
    }

    fn ip(arguments: &str) {
        let done = std::process::Command::new("ip")
            .args(arguments.split(' '))
            .status()
            .expect("ip runs");
        assert!(done.success(), "ip {arguments}");
    }

    fn rules_from(address: &str) -> Vec<String> {
        shown(&["rule"])
            .lines()
            .filter(|line| line.contains(&format!("from {address} ")))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by two_nets_from_the_start_send_through_the_first_in_a_namespace_of_its_own"]
    fn inside_two_nets_from_the_start_send_through_the_first() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let mut known = known();
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        let (main, side) = (interface_of("10.64.0.2"), interface_of("10.64.1.2"));
        let table = table_of_interface(&side);
        let expected = format!(
            "{}10.200.0.0/16 via 10.64.0.1 dev {side} proto 118 onlink \n",
            through(&main)
        );
        assert_eq!(ip_routes(&[]), expected);
        assert_eq!(ip_routes(&["show", "table", &table]), later(&side));
        assert_eq!(
            rules_from("10.64.1.2"),
            vec![format!("1000:\tfrom 10.64.1.2 lookup {table} proto 118")]
        );
        assert!(rules_from("10.64.0.2").is_empty());

        known
            .set(&[main_net(), side_net()])
            .expect("the same nets again are fine");
        assert_eq!(ip_routes(&[]), expected);
        assert_eq!(rules_from("10.64.1.2").len(), 1);
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_block_a_net_is_no_longer_the_way_to_goes_in_a_namespace_of_its_own"]
    fn inside_a_block_a_net_is_no_longer_the_way_to_goes() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let mut known = known();
        let side = |routes: &[&str]| net("side", "10.64.1.2", routes);
        known
            .set(&[main_net(), side(&["10.200.0.0/16", "10.201.0.0/16"])])
            .expect("the nets are set");
        let name = interface_of("10.64.1.2");
        assert!(ip_routes(&[]).contains("10.201.0.0/16"));
        known
            .set(&[main_net(), side(&["10.200.0.0/16"])])
            .expect("the nets are set again with one block fewer");
        let routes = ip_routes(&[]);
        assert!(
            !routes.contains("10.201.0.0/16"),
            "a block the net is no longer the way to goes: {routes}"
        );
        assert!(routes.contains(&format!(
            "10.200.0.0/16 via 10.64.0.1 dev {name} proto 118 onlink"
        )));
    }

    #[test]
    fn a_block_a_net_is_no_longer_the_way_to_goes_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_block_a_net_is_no_longer_the_way_to_goes"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    fn two_nets_from_the_start_send_through_the_first_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_two_nets_from_the_start_send_through_the_first"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_given_to_a_running_machine_never_takes_the_first_place_in_a_namespace_of_its_own"]
    fn inside_a_net_given_to_a_running_machine_never_takes_the_first_place() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let mut known = known();
        known.set(&[main_net()]).expect("the first net is set");
        let main = interface_of("10.64.0.2");
        known
            .set(&[side_net(), main_net()])
            .expect("the second net is given, even told first");
        let side = interface_of("10.64.1.2");
        assert_eq!(
            ip_routes(&[]),
            format!(
                "{}10.200.0.0/16 via 10.64.0.1 dev {side} proto 118 onlink \n",
                through(&main)
            )
        );
        let table = table_of_interface(&side);
        assert_eq!(ip_routes(&["show", "table", &table]), later(&side));
        assert_eq!(
            rules_from("10.64.1.2"),
            vec![format!("1000:\tfrom 10.64.1.2 lookup {table} proto 118")]
        );
    }

    #[test]
    fn a_net_given_to_a_running_machine_never_takes_the_first_place_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_given_to_a_running_machine_never_takes_the_first_place"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by when_the_first_net_is_taken_away_the_next_is_the_first_in_a_namespace_of_its_own"]
    fn inside_when_the_first_net_is_taken_away_the_next_is_the_first() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let mut known = known();
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        let side = interface_of("10.64.1.2");
        known
            .set(&[side_net()])
            .expect("the first net is taken away");
        let routes = ip_routes(&[]);
        assert!(routes.starts_with(&through(&side)), "{routes}");
        assert!(!routes.contains("10.64.0.2"), "{routes}");
        assert!(rules_from("10.64.1.2").is_empty(), "{}", shown(&["rule"]));

        known
            .set(&[side_net(), main_net()])
            .expect("the old first net is given back");
        let main = interface_of("10.64.0.2");
        let routes = ip_routes(&[]);
        assert!(routes.starts_with(&through(&side)), "{routes}");
        let table = table_of_interface(&main);
        assert_eq!(
            rules_from("10.64.0.2"),
            vec![format!("1000:\tfrom 10.64.0.2 lookup {table} proto 118")]
        );
    }

    #[test]
    fn when_the_first_net_is_taken_away_the_next_is_the_first_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_when_the_first_net_is_taken_away_the_next_is_the_first"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by an_answer_leaves_by_the_net_it_came_in_on_in_a_namespace_of_its_own"]
    fn inside_an_answer_leaves_by_the_net_it_came_in_on() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let mut known = known();
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        let (main, side) = (interface_of("10.64.0.2"), interface_of("10.64.1.2"));
        for setting in ["all", "default", &main, &side] {
            std::fs::write(format!("/proc/sys/net/ipv4/conf/{setting}/rp_filter"), "1")
                .expect("strict reverse path checks are set");
        }
        // A client of a public port on each net, 198.51.100.7: what comes in
        // on a net is taken, even with strict reverse path checks...
        for (net, address) in [(&main, "10.64.0.2"), (&side, "10.64.1.2")] {
            let taken = shown(&["route", "get", address, "from", "198.51.100.7", "iif", net]);
            assert!(taken.starts_with(&format!("local {address} ")), "{taken}");
        }
        // ...and its answer, from the address it came to, leaves by that net.
        let answer = shown(&["route", "get", "198.51.100.7", "from", "10.64.1.2"]);
        assert!(answer.contains(&format!(" dev {side} ")), "{answer}");
        let answer = shown(&["route", "get", "198.51.100.7", "from", "10.64.0.2"]);
        assert!(answer.contains(&format!(" dev {main} ")), "{answer}");
        // What the machine sends on its own goes through the first net, but
        // to the blocks a later net is the way to through that net.
        let own = shown(&["route", "get", "198.51.100.7"]);
        assert!(
            own.contains(&format!(" dev {main} src 10.64.0.2 ")),
            "{own}"
        );
        let own = shown(&["route", "get", "10.200.3.4"]);
        assert!(
            own.contains(&format!(" dev {side} src 10.64.1.2 ")),
            "{own}"
        );
    }

    #[test]
    fn an_answer_leaves_by_the_net_it_came_in_on_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_an_answer_leaves_by_the_net_it_came_in_on"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by one_net_alone_is_as_it_was_in_a_namespace_of_its_own"]
    fn inside_one_net_alone_is_as_it_was() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let rules = shown(&["rule"]);
        let tables = other_tables();
        let mut known = known();
        known.set(&[main_net()]).expect("the net is set");
        let main = interface_of("10.64.0.2");
        assert_eq!(ip_routes(&[]), through(&main));
        assert_eq!(shown(&["rule"]), rules);
        assert_eq!(other_tables(), tables);
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by the_machine_s_own_rules_and_routes_are_left_as_they_are_in_a_namespace_of_its_own"]
    fn inside_the_machine_s_own_rules_and_routes_are_left_as_they_are() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let tables = ["virtax0", "virtax1"].map(table_of_interface);
        // What a machine makes itself, as source-routing and multi-NIC setups
        // do: rules at any priority, its own table, and routes in the tables
        // init would take and in the main table where a later net would go.
        ip("rule add from 10.9.9.9 lookup 1500 priority 500");
        ip("rule add from 10.9.9.8 lookup 1000 priority 1000");
        ip("route add blackhole 192.0.2.0/24 table 1500");
        for table in &tables {
            ip(&format!("route add blackhole default table {table}"));
        }
        ip("route add blackhole 10.200.0.0/16");
        let theirs = shown(&["rule"]);
        let their_tables = other_tables();

        let mut known = known();
        known.set(&[main_net()]).expect("one net is set");
        assert_eq!(shown(&["rule"]), theirs, "one net makes and drops no rule");
        assert_eq!(
            other_tables(),
            their_tables,
            "one net touches no other table"
        );

        known
            .set(&[main_net(), side_net()])
            .expect("two nets are set");
        let side = interface_of("10.64.1.2");
        let table = table_of_interface(&side);
        let rules = shown(&["rule"]);
        for rule in theirs.lines() {
            assert!(rules.contains(rule), "{rule} is gone: {rules}");
        }
        assert_eq!(
            rules_from("10.64.1.2"),
            vec![format!("1000:\tfrom 10.64.1.2 lookup {table} proto 118")]
        );
        let now = other_tables();
        for route in their_tables.lines() {
            assert!(now.contains(route), "{route} is gone: {now}");
        }
        assert_eq!(
            ip_routes(&["show", "table", &table]),
            format!("blackhole default \n10.64.0.1 dev {side} proto 118 scope link \n"),
            "the machine's default in the table stays"
        );
        assert!(
            ip_routes(&[]).contains("blackhole 10.200.0.0/16 \n"),
            "{}",
            ip_routes(&[])
        );

        known
            .set(&[main_net()])
            .expect("the later net is taken away");
        assert_eq!(shown(&["rule"]), theirs, "init's rule alone went");
        known
            .set(&[main_net(), side_net()])
            .expect("and given back");
        known
            .set(&[main_net(), side_net()])
            .expect("and told again");
        assert_eq!(rules_from("10.9.9.9").len(), 1);
        assert_eq!(rules_from("10.9.9.8").len(), 1);
    }

    #[test]
    fn the_machine_s_own_rules_and_routes_are_left_as_they_are_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_the_machine_s_own_rules_and_routes_are_left_as_they_are"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    fn one_net_alone_is_as_it_was_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own("nets::tests::inside_one_net_alone_is_as_it_was"),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_connected_net_alone_is_the_way_to_everything_in_a_namespace_of_its_own"]
    fn inside_a_connected_net_alone_is_the_way_to_everything() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        two_interfaces();
        let rules = shown(&["rule"]);
        let mut known = known();
        known
            .set(&[net("connected", "10.200.0.5", &["10.200.0.0/16"])])
            .expect("the net is set");
        let connected = interface_of("10.200.0.5");
        assert_eq!(ip_routes(&[]), through(&connected));
        assert_eq!(shown(&["rule"]), rules);
    }

    #[test]
    fn a_connected_net_alone_is_the_way_to_everything_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_connected_net_alone_is_the_way_to_everything"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    fn a_route_is_an_address_or_a_block() {
        assert_eq!(
            block("10.200.0.0/16"),
            Some(("10.200.0.0".parse().unwrap(), 16))
        );
        assert_eq!(
            block("10.200.0.9"),
            Some(("10.200.0.9".parse().unwrap(), 32))
        );
        assert_eq!(block("10.200.0.0/33"), None);
        assert_eq!(block("fd00::/8"), None);
    }

    /// A tap, as the stand-in for one of the machine's virtio nets, with the
    /// hardware address the vmm gives the net with `address`.
    fn tap(name: &str, address: &str) {
        let mac = mac(address.parse().unwrap())
            .map(|byte| format!("{byte:02x}"))
            .join(":");
        ip(&format!("tuntap add {name} mode tap"));
        ip(&format!("link set {name} address {mac}"));
    }

    /// bond0 as a bonding driver built into the kernel makes it, down and
    /// with no address; a bridge stands in for it where the test runs.
    fn bond0() -> String {
        ip("link add bond0 type bridge");
        link_of("bond0")
    }

    fn link_of(name: &str) -> String {
        shown(&["-o", "link", "show", name])
    }

    fn addresses_of(name: &str) -> String {
        shown(&["-o", "-4", "addr", "show", name])
    }

    fn the_machine_s_nets(patience: Duration) -> Known {
        Known::taking(&["tun"], patience)
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_whose_device_comes_late_waits_for_it_and_bond0_is_left_in_a_namespace_of_its_own"]
    fn inside_a_net_whose_device_comes_late_waits_for_it_and_bond0_is_left() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        let bond = bond0();
        tap("vxm", "10.64.0.2");
        let mut known = the_machine_s_nets(Duration::from_secs(10));
        known.set(&[main_net()]).expect("the first net is set");
        let coming = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(1));
            tap("vxs", "10.64.1.2");
        });
        let started = Instant::now();
        known
            .set(&[main_net(), side_net()])
            .expect("the plugged net is set once its device comes");
        let took = started.elapsed();
        coming.join().unwrap();
        assert!(
            took >= Duration::from_millis(900),
            "it did not wait: {took:?}"
        );
        assert_eq!(interface_of("10.64.1.2"), "vxs");
        assert!(
            addresses_of("vxs").contains("10.64.1.2/32"),
            "{}",
            addresses_of("vxs")
        );
        assert_eq!(link_of("bond0"), bond, "bond0 is untouched");
        assert_eq!(addresses_of("bond0"), "");
    }

    #[test]
    fn a_net_whose_device_comes_late_waits_for_it_and_bond0_is_left_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_whose_device_comes_late_waits_for_it_and_bond0_is_left"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_whose_device_never_comes_is_refused_for_now_in_a_namespace_of_its_own"]
    fn inside_a_net_whose_device_never_comes_is_refused_for_now() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        let bond = bond0();
        tap("vxm", "10.64.0.2");
        let mut known = the_machine_s_nets(Duration::from_millis(500));
        known.set(&[main_net()]).expect("the first net is set");
        let refused = known.set(&[main_net(), side_net()]);
        assert!(
            matches!(&refused, Err(unset) if Known::no_interface(unset) == Some("side")),
            "{refused:?}"
        );
        assert_eq!(link_of("bond0"), bond, "bond0 is untouched");
        assert_eq!(addresses_of("bond0"), "");
        tap("vxs", "10.64.1.2");
        known
            .set(&[main_net(), side_net()])
            .expect("asked again once the device came, the net is set");
        assert!(addresses_of("vxs").contains("10.64.1.2/32"));
    }

    #[test]
    fn a_net_whose_device_never_comes_is_refused_for_now_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_whose_device_never_comes_is_refused_for_now"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// Issue 2454: a machine carried on from a point, under an init that
    /// knows nothing of its nets (one an older library handed nothing of
    /// them, or a point of one), is told its net with a new address: the
    /// device its net was set on before, with the address its hardware
    /// address follows from, is that net, and takes the new address at once,
    /// not after the patience; the source's address is gone from it. And one
    /// handed what the library before knew of the nets sets it at once too.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_carried_net_an_init_knows_nothing_of_is_set_at_once_in_a_namespace_of_its_own"]
    fn inside_a_carried_net_an_init_knows_nothing_of_is_set_at_once() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        tap("vxm", "10.64.0.2");
        let mut before = the_machine_s_nets(Duration::from_secs(10));
        before
            .set(&[main_net()])
            .expect("the source's init sets its net");
        let told = net("main", "10.64.0.9", &[]);
        let handed = before.handed();
        for (known, carried, how) in [
            (
                the_machine_s_nets(Duration::from_secs(10)),
                carried_on(told.clone(), "10.64.0.2"),
                "knowing nothing, told its former address",
            ),
            (
                the_machine_s_nets(Duration::from_secs(10)),
                told.clone(),
                "knowing nothing, one net and one device, nothing told",
            ),
            (
                Known {
                    drivers: &["tun"],
                    patience: Duration::from_secs(10),
                    ..Known::taken(Some(handed.clone()))
                },
                told.clone(),
                "handed what the library before knew",
            ),
        ] {
            let mut known = known;
            let started = Instant::now();
            known
                .set(std::slice::from_ref(&carried))
                .expect("the carried net is set");
            let took = started.elapsed();
            assert!(took < Duration::from_secs(1), "{how}: it waited {took:?}");
            let addresses = addresses_of("vxm");
            assert!(addresses.contains("10.64.0.9/32"), "{how}: {addresses}");
            assert!(
                !addresses.contains("10.64.0.2/"),
                "{how}: the source's address is gone: {addresses}"
            );
            the_machine_s_nets(Duration::from_secs(10))
                .set(&[main_net()])
                .expect("set back for the next");
        }
    }

    /// A carried net that cannot be paired (another net's device has not
    /// come) waits as before, but its source's address is taken off at once:
    /// the machine never answers on another machine's address while it waits.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_waiting_carried_net_loses_its_source_s_address_at_once_in_a_namespace_of_its_own"]
    fn inside_a_waiting_carried_net_loses_its_source_s_address_at_once() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        tap("vxm", "10.64.0.2");
        tap("vxo", "10.64.2.2");
        the_machine_s_nets(Duration::from_secs(10))
            .set(&[main_net(), net("other", "10.64.2.2", &[])])
            .expect("the source's init sets its nets");
        let mut known = the_machine_s_nets(Duration::from_secs(2));
        let watching = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(300));
            (addresses_of("vxm"), addresses_of("vxo"))
        });
        // `other` is not told: a net the worker names no address for.
        let _ = known.set(&[
            carried_on(net("main", "10.64.0.9", &[]), "10.64.0.2"),
            side_net(),
        ]);
        let (meanwhile, untold) = watching.join().unwrap();
        assert!(
            !meanwhile.contains("10.64.0.2/"),
            "the source's address stays while the net waits: {meanwhile}"
        );
        assert!(
            untold.contains("10.64.2.2/"),
            "a net not told keeps its address: {untold}"
        );
    }

    #[test]
    fn a_waiting_carried_net_loses_its_source_s_address_at_once_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_waiting_carried_net_loses_its_source_s_address_at_once"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// A library handed nothing of the nets by the one before (an older
    /// build) rebuilds which interface each is from the nets it was told, by
    /// the hardware addresses the library before gave them: two nets told new
    /// addresses and no former address (a wake after the replace, before the
    /// begin set them) are set at once, each on its own device.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_library_handed_no_nets_rebuilds_them_from_what_was_told_in_a_namespace_of_its_own"]
    fn inside_a_library_handed_no_nets_rebuilds_them_from_what_was_told() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        tap("vxm", "10.64.0.2");
        tap("vxs", "10.64.1.2");
        let told = [main_net(), side_net()];
        the_machine_s_nets(Duration::from_secs(10))
            .set(&told)
            .expect("the library before sets its nets");
        let mut lost = the_machine_s_nets(Duration::from_secs(10));
        lost.rebuild(&[net("gone", "10.64.9.2", &[]), side_net()]);
        assert_eq!(
            lost.first.as_deref(),
            Some("gone"),
            "the first told stays the first, its device found or not"
        );
        let mut known = the_machine_s_nets(Duration::from_secs(10));
        known.rebuild(&told);
        let started = Instant::now();
        known
            .set(&[
                net("main", "10.64.0.9", &[]),
                net("side", "10.64.1.9", &["10.200.0.0/16"]),
            ])
            .expect("the nets are set");
        let took = started.elapsed();
        assert!(took < Duration::from_secs(1), "it waited {took:?}");
        assert!(
            addresses_of("vxm").contains("10.64.0.9/32"),
            "{}",
            addresses_of("vxm")
        );
        assert!(
            addresses_of("vxs").contains("10.64.1.9/32"),
            "{}",
            addresses_of("vxs")
        );
    }

    #[test]
    fn a_library_handed_no_nets_rebuilds_them_from_what_was_told_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_library_handed_no_nets_rebuilds_them_from_what_was_told"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    fn a_carried_net_an_init_knows_nothing_of_is_set_at_once_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_carried_net_an_init_knows_nothing_of_is_set_at_once"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// The carried interfaces are taken only when they and the nets without
    /// an interface are as many: a net whose device has not come while the
    /// others are known waits as before, and an interface without the
    /// address its hardware address follows from is never taken so.
    #[test]
    fn a_carried_net_is_paired_by_its_former_address_and_by_order_only_when_sure() {
        let carried = |index, name, from: &str| Interface {
            carried: true,
            ..interface(index, name, mac(from.parse().unwrap()))
        };
        let formerly = |net: &str, address: &str, former: &str| Wanted {
            former: Some(former.parse().unwrap()),
            ..wanted(net, address)
        };
        let both = [
            carried(2, "eth0", "10.64.0.2"),
            carried(3, "eth1", "10.64.1.2"),
        ];
        let swapped = [
            formerly("b", "10.64.1.9", "10.64.1.2"),
            formerly("a", "10.64.0.9", "10.64.0.2"),
        ];
        let chosen = choose(&BTreeMap::new(), &swapped, &both, false, &[]).expect("both are named");
        assert_eq!(
            chosen
                .iter()
                .map(|(net, interface)| (net.net.as_str(), interface.index))
                .collect::<Vec<_>>(),
            [("b", 3), ("a", 2)],
            "by the device each former address names, not by order"
        );
        let untold = [wanted("a", "10.64.0.9"), wanted("b", "10.64.1.9")];
        assert!(
            choose(&BTreeMap::new(), &untold, &both, false, &[]).is_err(),
            "several nets with nothing told are never paired by order"
        );
        let one = [carried(2, "eth0", "10.64.0.2")];
        let chosen = choose(&BTreeMap::new(), &untold[..1], &one, false, &[])
            .expect("one net and one device is sure");
        assert_eq!(chosen[0].1.index, 2);
        assert!(
            choose(
                &BTreeMap::new(),
                &[formerly("a", "10.64.0.9", "10.64.5.5")],
                &one,
                false,
                &[]
            )
            .is_err(),
            "a former address naming no device waits"
        );
        let uncarried = [interface(2, "eth0", mac("10.64.0.2".parse().unwrap()))];
        assert!(
            choose(&BTreeMap::new(), &untold[..1], &uncarried, false, &[]).is_err(),
            "an interface with no sign of an init before is not taken before the patience"
        );
    }

    /// What 0.1.16 left in a machine whose plugged net came late: bond0 with
    /// the net's hardware address and address, up, and the net's own device
    /// down with nothing. A new init, which knows nothing of it, heals it.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_0_1_16_gave_to_bond0_moves_to_its_device_in_a_namespace_of_its_own"]
    fn inside_a_net_0_1_16_gave_to_bond0_moves_to_its_device() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        bond0();
        tap("vxm", "10.64.0.2");
        tap("vxs", "10.64.1.2");
        ip("link set bond0 address 02:00:0a:40:01:02");
        ip("addr add 10.64.1.2/32 dev bond0");
        ip("link set bond0 up");
        ip("link set vxm up");
        ip("addr add 10.64.0.2/32 dev vxm");

        let mut known = the_machine_s_nets(Duration::from_secs(10));
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        assert!(
            addresses_of("vxs").contains("10.64.1.2/32"),
            "{}",
            addresses_of("vxs")
        );
        let vxs = link_of("vxs");
        assert!(vxs.contains(",UP") || vxs.contains("<UP"), "{vxs}");
        assert_eq!(addresses_of("bond0"), "", "the address left bond0");
        let bond = link_of("bond0");
        assert!(
            !bond.contains(",UP") && !bond.contains("<UP"),
            "bond0 is down: {bond}"
        );
        let table = table_of_interface("vxs");
        assert_eq!(
            rules_from("10.64.1.2"),
            vec![format!("1000:\tfrom 10.64.1.2 lookup {table} proto 118")]
        );
    }

    #[test]
    fn a_net_0_1_16_gave_to_bond0_moves_to_its_device_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_0_1_16_gave_to_bond0_moves_to_its_device"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// What the machine makes over its nets shares their hardware addresses
    /// and may hold their addresses: a VLAN over a net, a bridge over another
    /// that the net's address moved to. Init leaves them as they are.
    #[test]
    #[ignore = "run inside a net namespace of its own by what_the_machine_makes_over_its_nets_is_left_as_it_is_in_a_namespace_of_its_own"]
    fn inside_what_the_machine_makes_over_its_nets_is_left_as_it_is() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        tap("vxm", "10.64.0.2");
        tap("vxs", "10.64.1.2");
        let mut known = the_machine_s_nets(Duration::from_secs(10));
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        ip("link add link vxm name vxm.10 type vlan id 10");
        ip("addr add 192.0.2.10/24 dev vxm.10");
        ip("link set vxm.10 up");
        ip("link add br0 type bridge");
        ip("link set vxs master br0");
        ip("link set br0 address 02:00:0a:40:01:02");
        ip("addr del 10.64.1.2/32 dev vxs");
        ip("addr add 10.64.1.2/32 dev br0");
        ip("link set br0 up");
        let made = |name: &str| (link_of(name), addresses_of(name));
        let (vlan, bridge) = (made("vxm.10"), made("br0"));
        assert!(
            vlan.0.contains("02:00:0a:40:00:02"),
            "the VLAN has the net's: {}",
            vlan.0
        );
        for _ in 0..2 {
            known
                .set(&[main_net(), side_net()])
                .expect("the nets are set again");
            assert_eq!(made("vxm.10"), vlan, "the VLAN over the first net");
            assert_eq!(made("br0"), bridge, "the bridge over the later net");
        }
    }

    #[test]
    fn what_the_machine_makes_over_its_nets_is_left_as_it_is_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_what_the_machine_makes_over_its_nets_is_left_as_it_is"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// Once the patience is spent, a net without its own device takes, by
    /// order, one of the machine's nets that is up or came while init waited,
    /// never one there before and down: a net being taken away.
    #[test]
    fn a_net_taken_by_order_takes_no_device_there_before_and_down() {
        let nets = [wanted("main", "10.64.0.2"), wanted("side", "10.64.1.2")];
        let main = interface(3, "eth0", mac("10.64.0.2".parse().unwrap()));
        let going = Interface {
            up: false,
            ..interface(4, "eth1", [2, 0, 9, 9, 9, 9])
        };
        let before = [3, 4];
        let refused = choose(
            &BTreeMap::new(),
            &nets,
            &[main.clone(), going.clone()],
            true,
            &before,
        );
        assert!(matches!(refused, Err(Unset::NoInterface(net)) if net == "side"));
        let chosen = choose(
            &BTreeMap::new(),
            &nets,
            &[main.clone(), going.clone()],
            true,
            &[3],
        )
        .unwrap();
        assert_eq!(chosen[1].1.name, "eth1", "one that came while init waited");
        let up = Interface { up: true, ..going };
        let chosen = choose(&BTreeMap::new(), &nets, &[main, up], true, &before).unwrap();
        assert_eq!(chosen[1].1.name, "eth1", "one that is up");
    }

    /// The machine makes a net's device a port of its own bridge (or bond)
    /// and moves the net's address to it: init leaves the port as the
    /// machine set it, the first net's as a later one's, and sets the net
    /// again once the machine lets the port go. A later net keeps its rule
    /// and its table, which go out through the bridge: an answer from its
    /// address leaves by it.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_s_device_the_machine_made_a_port_is_left_as_it_set_it_in_a_namespace_of_its_own"]
    fn inside_a_net_s_device_the_machine_made_a_port_is_left_as_it_set_it() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        tap("vxm", "10.64.0.2");
        tap("vxs", "10.64.1.2");
        let mut known = the_machine_s_nets(Duration::from_secs(10));
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        for (bridge, port, address) in [("brm", "vxm", "10.64.0.2"), ("brs", "vxs", "10.64.1.2")] {
            ip(&format!("link add {bridge} type bridge"));
            ip(&format!("link set {port} master {bridge}"));
            ip(&format!("addr del {address}/32 dev {port}"));
            ip(&format!("addr add {address}/32 dev {bridge}"));
            ip(&format!("link set {bridge} up"));
        }
        let seen = || ["vxm", "vxs", "brm", "brs"].map(|name| (link_of(name), addresses_of(name)));
        let before = seen();
        let table = table_of_interface("vxs");
        for _ in 0..2 {
            known
                .set(&[main_net(), side_net()])
                .expect("the nets are set again");
            assert_eq!(
                seen(),
                before,
                "the ports and their bridges are as the machine set them"
            );
            assert_eq!(
                rules_from("10.64.1.2"),
                vec![format!("1000:\tfrom 10.64.1.2 lookup {table} proto 118")]
            );
            assert_eq!(ip_routes(&["show", "table", &table]), later("brs"));
            let answer = shown(&["route", "get", "198.51.100.7", "from", "10.64.1.2"]);
            assert!(
                answer.contains(" dev brs "),
                "the answer leaves by the bridge: {answer}"
            );
        }
        ip("link set vxs nomaster");
        ip("addr del 10.64.1.2/32 dev brs");
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set once a port is let go");
        assert!(
            addresses_of("vxs").contains("10.64.1.2/32"),
            "{}",
            addresses_of("vxs")
        );
        assert_eq!(seen()[0], before[0], "the first net's port is still left");
    }

    #[test]
    fn a_net_s_device_the_machine_made_a_port_is_left_as_it_set_it_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_s_device_the_machine_made_a_port_is_left_as_it_set_it"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// A later net whose device the machine made a port of its own bridge is
    /// taken away: its device goes, the bridge stays, and none of init's
    /// routes for the net is left going out through the bridge, neither in
    /// its table nor to its blocks in the main table.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_port_s_net_taken_away_leaves_no_route_of_init_s_through_its_master_in_a_namespace_of_its_own"]
    fn inside_a_port_s_net_taken_away_leaves_no_route_of_init_s_through_its_master() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        tap("vxm", "10.64.0.2");
        tap("vxs", "10.64.1.2");
        let mut known = the_machine_s_nets(Duration::from_secs(10));
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set");
        ip("link add brs type bridge");
        ip("link set vxs master brs");
        ip("addr del 10.64.1.2/32 dev vxs");
        ip("addr add 10.64.1.2/32 dev brs");
        ip("link set brs up");
        known
            .set(&[main_net(), side_net()])
            .expect("the nets are set again, the later one a port");
        let table = table_of_interface("vxs");
        assert_eq!(ip_routes(&["show", "table", &table]), later("brs"));
        assert!(
            ip_routes(&[]).contains("10.200.0.0/16 via 10.64.0.1 dev brs proto 118 onlink"),
            "{}",
            ip_routes(&[])
        );
        ip("link del vxs");
        known
            .set(&[main_net()])
            .expect("the later net is taken away");
        let through = |routes: String| {
            routes
                .lines()
                .filter(|line| line.contains(" dev brs ") && line.contains("proto 118"))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            through(ip_routes(&["show", "table", &table])),
            Vec::<String>::new()
        );
        assert_eq!(
            through(ip_routes(&[])),
            Vec::<String>::new(),
            "the block's route went"
        );
        assert!(rules_from("10.64.1.2").is_empty(), "{}", shown(&["rule"]));
        assert!(link_of("brs").contains("brs"), "the bridge stays");
    }

    #[test]
    fn a_port_s_net_taken_away_leaves_no_route_of_init_s_through_its_master_in_a_namespace_of_its_own()
     {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_port_s_net_taken_away_leaves_no_route_of_init_s_through_its_master"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// Issue 2050: a telling waits for net B's card while a newer telling
    /// comes and sets net A on A's card, which came during that wait. The
    /// older telling gives up as the newer one comes, sets nothing, and A's
    /// card keeps A's address and hardware address, also after the older
    /// wait's patience. (Before, the older one took A's card by order when
    /// its patience ran out, and set B's address and hardware address on it.)
    #[test]
    #[ignore = "run inside a net namespace of its own by an_older_telling_gives_up_as_a_newer_one_comes_and_sets_nothing_in_a_namespace_of_its_own"]
    fn inside_an_older_telling_gives_up_as_a_newer_one_comes_and_sets_nothing() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        let state = the_machine_s_nets(Duration::from_secs(2));
        let newer = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut older = state.clone();
        let waiting = std::thread::spawn({
            let newer = Arc::clone(&newer);
            move || {
                older.set_unless(&[net("eth0", "10.64.1.2", &[])], &|| {
                    newer.load(std::sync::atomic::Ordering::SeqCst)
                })
            }
        });
        std::thread::sleep(Duration::from_millis(300));
        tap("vxa", "10.64.0.2");
        newer.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut newest = state.clone();
        newest
            .set(&[net("eth0", "10.64.0.2", &[])])
            .expect("the newer telling sets its net");
        let gave_up = waiting.join().unwrap();
        assert!(
            matches!(gave_up, Err(Unset::Superseded)),
            "the older telling gave up: {gave_up:?}"
        );
        std::thread::sleep(Duration::from_secs(2));
        let now = addresses_of("vxa");
        assert!(
            now.contains("10.64.0.2/32") && !now.contains("10.64.1.2"),
            "{now}"
        );
        assert!(
            link_of("vxa").contains("02:00:0a:40:00:02"),
            "{}",
            link_of("vxa")
        );
    }

    #[test]
    fn an_older_telling_gives_up_as_a_newer_one_comes_and_sets_nothing_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_an_older_telling_gives_up_as_a_newer_one_comes_and_sets_nothing"
            ),
            "the test failed inside a namespace of its own"
        );
    }

    /// The last look, once the patience is over, takes a card by order: a
    /// newer telling that came by then makes the older one give up before
    /// that look, not set its address on the newer net's card.
    #[test]
    #[ignore = "run inside a net namespace of its own by a_newer_telling_by_the_last_look_takes_no_card_by_order_in_a_namespace_of_its_own"]
    fn inside_a_newer_telling_by_the_last_look_takes_no_card_by_order() {
        crate::off_the_host::refuse_on_this_host(&[crate::off_the_host::Namespace::Net]);
        let patience = Duration::from_millis(500);
        let mut older = the_machine_s_nets(patience);
        let since = std::time::Instant::now();
        let coming = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            tap("vxa", "10.64.0.2");
            ip("link set vxa up");
        });
        // The newer telling comes just as the patience runs out.
        let done = older.set_unless(&[net("eth0", "10.64.1.2", &[])], &|| {
            since.elapsed() >= patience
        });
        coming.join().unwrap();
        assert!(matches!(done, Err(Unset::Superseded)), "{done:?}");
        assert!(
            !addresses_of("vxa").contains("10.64.1.2"),
            "{}",
            addresses_of("vxa")
        );
    }

    #[test]
    fn a_newer_telling_by_the_last_look_takes_no_card_by_order_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_newer_telling_by_the_last_look_takes_no_card_by_order"
            ),
            "the test failed inside a namespace of its own"
        );
    }
}
