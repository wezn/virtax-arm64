//! The host kernel's own record of connections (its connection tracking),
//! read and pruned over ctnetlink: the record the masquerade to the outside
//! keeps of each machine's connection, by which the outside's answers come
//! back. An address that leaves its machine takes its record with it, so that
//! nothing the outside still sends to the old owner reaches the new one, and
//! the new one sends nothing in a connection the old one opened.

use std::io;
use std::net::Ipv4Addr;

use netlink_sys::protocols::NETLINK_NETFILTER;
use netlink_sys::{Socket, SocketAddr};

use crate::Error;

const NLMSG_HEADER: usize = 16;
const NLMSG_ERROR: u16 = 2;
const NLMSG_DONE: u16 = 3;
const NLM_F_REQUEST: u16 = 1;
const NLM_F_ACK: u16 = 4;
const NLM_F_DUMP: u16 = 0x300;
const NFNL_SUBSYS_CTNETLINK: u16 = 1;
const IPCTNL_MSG_CT_NEW: u16 = 0;
const IPCTNL_MSG_CT_GET: u16 = 1;
const IPCTNL_MSG_CT_DELETE: u16 = 2;
const AF_INET: u8 = 2;
const NFGENMSG: usize = 4;
const NLA_HEADER: usize = 4;
const NLA_TYPE_MASK: u16 = 0x3fff;
const CTA_TUPLE_ORIG: u16 = 1;
const CTA_ZONE: u16 = 18;
const CTA_TUPLE_IP: u16 = 1;
const CTA_IP_V4_SRC: u16 = 1;
const CTA_IP_V4_DST: u16 = 2;

/// One connection of the host's record: the attributes that name it, as the
/// kernel gave them, to be given back to delete it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Tracked {
    source: Ipv4Addr,
    destination: Ipv4Addr,
    /// The original tuple's attribute and the zone's, whole, padded.
    names: Vec<u8>,
}

/// Deletes every connection the host's kernel tracks whose original source or
/// original destination is an address `of` takes. Says how many went. The
/// kernel deletes a connection only by its whole tuple, so the record is read
/// once and those taken are deleted one by one; one gone meanwhile is counted
/// as gone.
pub(crate) fn forget(of: impl Fn(Ipv4Addr) -> bool) -> Result<usize, Error> {
    #[cfg(test)]
    if REFUSED.get() {
        return Err(Error::Netlink {
            action: "reading the host's connection tracking, refused as a test asks".to_owned(),
            source: io::Error::from_raw_os_error(libc::EPERM),
        });
    }
    let mut link = Ctnetlink::open()?;
    // Only what is taken is kept as the record is read: never the whole
    // table, under the network's lock.
    let tracked = link
        .dump(|connection| of(connection.source) || of(connection.destination))
        .map_err(read_failed)?;
    let mut forgotten = 0;
    for connection in &tracked {
        match link.delete(connection) {
            Ok(()) => forgotten += 1,
            Err(error) if error.raw_os_error() == Some(libc::ENOENT) => forgotten += 1,
            Err(source) => {
                return Err(Error::Netlink {
                    action: format!(
                        "deleting the host's tracking of {} to {}",
                        connection.source, connection.destination
                    ),
                    source,
                });
            }
        }
    }
    Ok(forgotten)
}

#[cfg(test)]
thread_local! {
    /// Whether this thread's forgets are refused, as a host's kernel may
    /// refuse them: for tests of what follows a failed forget.
    pub(crate) static REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The original sources and destinations of every connection the host's
/// kernel tracks, for tests to look at.
#[cfg(test)]
pub(crate) fn tracked() -> Result<Vec<(Ipv4Addr, Ipv4Addr)>, Error> {
    let tracked = Ctnetlink::open()?.dump(|_| true).map_err(read_failed)?;
    Ok(tracked
        .into_iter()
        .map(|connection| (connection.source, connection.destination))
        .collect())
}

/// Whether the host's kernel answers its connection tracking over netlink.
#[cfg(test)]
pub(crate) fn answers() -> bool {
    unanswered().is_none()
}

/// Why the host's kernel does not answer a read of its connection tracking.
#[derive(Debug)]
pub(crate) enum Unanswered {
    /// It refuses it as a kernel without ctnetlink (nf_conntrack_netlink)
    /// does, as nfnetlink refuses a subsystem it does not have.
    Refuses(Lacking),
    /// The read failed otherwise: the kernel may well have it.
    Failed(Error),
}

/// What is known of a kernel that refuses ctnetlink, from its /proc, /boot
/// and /lib/modules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lacking {
    /// It takes no modules, and has it not built in.
    TakesNoModules,
    /// Its configuration leaves it out, and no module for it is installed.
    BuiltWithout,
    /// Its configuration has it as a module, not loaded.
    BuiltAsModule,
    /// A module for it is installed, not loaded.
    ModuleThere,
    /// Its configuration has it built in, and it still refuses.
    BuiltIn,
    /// Neither /proc/config.gz nor /boot/config-<release> reads.
    ConfigUnread,
    /// The running kernel's release does not read, or is no name of one.
    ReleaseUnread,
    /// The worker's /proc does not show whether the kernel takes modules.
    PartialProc,
}

impl std::fmt::Display for Lacking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const BUILT: &str = "a kernel built with CONFIG_NF_CT_NETLINK gives it";
        const LOAD: &str = "load it with `modprobe nf_conntrack_netlink`; where that fails, see whether kernel.modules_disabled is 1, the kernel is locked down or a security module refuses the load, or an upgrade removed the running kernel's modules (a reboot into the installed kernel brings them back)";
        let (what, gives) = match self {
            Self::TakesNoModules => ("the kernel takes no modules and has it not built in", BUILT),
            Self::BuiltWithout => (
                "the kernel is built without CONFIG_NF_CT_NETLINK and has no module for it",
                "a kernel built with it, or its module installed, gives it",
            ),
            Self::BuiltAsModule => ("the kernel has it as a module, which is not loaded", LOAD),
            Self::ModuleThere => ("a module for it is installed, which is not loaded", LOAD),
            Self::BuiltIn => (
                "the kernel's configuration has it built in, yet it refuses (the configuration may be another kernel's)",
                LOAD,
            ),
            Self::ConfigUnread => (
                "neither /proc/config.gz nor /boot/config-<release> reads, so whether the kernel has it is not known",
                LOAD,
            ),
            Self::ReleaseUnread => (
                "the running kernel's release does not read, so whether the kernel has it is not known",
                LOAD,
            ),
            Self::PartialProc => (
                "this worker's /proc does not show whether the kernel takes modules (mounted with subset=pid?)",
                LOAD,
            ),
        };
        write!(f, "{what}: {gives}")
    }
}

/// Why the host's kernel does not answer a read of its connection tracking
/// that keeps nothing; none when it answers.
pub(crate) fn unanswered() -> Option<Unanswered> {
    let read = Ctnetlink::open().and_then(|mut link| link.dump(|_| false).map_err(read_failed));
    match read {
        Ok(_) => None,
        Err(Error::Netlink { source, .. }) if source.raw_os_error() == Some(libc::EINVAL) => {
            Some(Unanswered::Refuses(lacking_at(&host_root())))
        }
        Err(error) => Some(Unanswered::Failed(error)),
    }
}

/// Where the host's /proc, /boot and /lib/modules are found: `/`.
fn host_root() -> std::path::PathBuf {
    #[cfg(test)]
    if let Some(root) = HOST.with_borrow(Clone::clone) {
        return root;
    }
    std::path::PathBuf::from("/")
}

/// What is known of the kernel whose /proc, /boot and /lib/modules are under
/// `root`, and which refuses ctnetlink.
pub(crate) fn lacking_at(root: &std::path::Path) -> Lacking {
    // A /proc that shows /proc/sys is whole (one mounted with subset=pid
    // shows neither it nor /proc/modules), and there /proc/modules and
    // /proc/sys/kernel/modprobe are both missing exactly where the kernel
    // takes no modules.
    let Some(release) = read_at_most(&root.join("proc/sys/kernel/osrelease")) else {
        return Lacking::PartialProc;
    };
    if !root.join("proc/modules").exists() && !root.join("proc/sys/kernel/modprobe").exists() {
        return Lacking::TakesNoModules;
    }
    let release = release.trim();
    if release.is_empty() || release.contains('/') || release == "." || release == ".." {
        return Lacking::ReleaseUnread;
    }
    let Some(config) = config_gz(&root.join("proc/config.gz"))
        .or_else(|| read_at_most(&root.join("boot").join(format!("config-{release}"))))
    else {
        return Lacking::ConfigUnread;
    };
    for line in config.lines() {
        match line.trim() {
            "CONFIG_NF_CT_NETLINK=m" => return Lacking::BuiltAsModule,
            "CONFIG_NF_CT_NETLINK=y" => return Lacking::BuiltIn,
            _ => {}
        }
    }
    if module_under(&root.join("lib/modules").join(release)) {
        return Lacking::ModuleThere;
    }
    Lacking::BuiltWithout
}

/// The most of a kernel's file that is read: a configuration is some
/// hundreds of KiB.
const MOST_READ: u64 = 16 << 20;

fn read_at_most(path: &std::path::Path) -> Option<String> {
    use std::io::Read;
    let mut text = String::new();
    std::fs::File::open(path)
        .ok()?
        .take(MOST_READ)
        .read_to_string(&mut text)
        .ok()?;
    Some(text)
}

fn config_gz(path: &std::path::Path) -> Option<String> {
    use std::io::Read;
    let mut text = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(path).ok()?.take(MOST_READ))
        .take(MOST_READ)
        .read_to_string(&mut text)
        .ok()?;
    Some(text)
}

/// Whether a module for ctnetlink is under `directory`, compressed or not.
fn module_under(directory: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => module_under(&path),
            _ => entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("nf_conntrack_netlink.ko")),
        }
    })
}

/// What a stand-in for the host's kernel answers a read of its tracking with.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StandIn {
    /// The kernel itself.
    Real,
    /// This errno: `EINVAL` as a kernel without nf_conntrack_netlink does.
    Fails(i32),
}

#[cfg(test)]
thread_local! {
    /// What this thread's reads of the host's tracking are answered with.
    pub(crate) static KERNEL: std::cell::Cell<StandIn> = const { std::cell::Cell::new(StandIn::Real) };
    /// Where this thread's host's files are taken from, when not `/`.
    pub(crate) static HOST: std::cell::RefCell<Option<std::path::PathBuf>> = const { std::cell::RefCell::new(None) };
}

/// The module by which the host's kernel answers its connection tracking.
pub(crate) const MODULE: &str = "nf_conntrack_netlink";

/// What a failed read of the host's tracking says: a kernel without
/// ctnetlink is named as such.
fn read_failed(source: io::Error) -> Error {
    let action = match source.raw_os_error() {
        Some(libc::EINVAL) => {
            "reading the host's connection tracking: the host's kernel answers none over netlink (nf_conntrack_netlink is not there)"
        }
        _ => "reading the host's connection tracking",
    };
    Error::Netlink {
        action: action.to_owned(),
        source,
    }
}

struct Ctnetlink {
    socket: Socket,
    sequence: u32,
}

impl Ctnetlink {
    fn open() -> Result<Self, Error> {
        let failed = |source| Error::Netlink {
            action: "opening a socket to the host's connection tracking".to_owned(),
            source,
        };
        let mut socket = Socket::new(NETLINK_NETFILTER).map_err(failed)?;
        socket.bind_auto().map_err(failed)?;
        socket.connect(&SocketAddr::new(0, 0)).map_err(failed)?;
        Ok(Self {
            socket,
            sequence: 0,
        })
    }

    fn request(&mut self, kind: u16, flags: u16, attributes: &[u8]) -> io::Result<u32> {
        self.sequence = self.sequence.wrapping_add(1);
        let length = NLMSG_HEADER + NFGENMSG + attributes.len();
        let mut message = Vec::with_capacity(length);
        message.extend_from_slice(&u32::try_from(length).unwrap_or(u32::MAX).to_ne_bytes());
        message.extend_from_slice(&((NFNL_SUBSYS_CTNETLINK << 8) | kind).to_ne_bytes());
        message.extend_from_slice(&(NLM_F_REQUEST | flags).to_ne_bytes());
        message.extend_from_slice(&self.sequence.to_ne_bytes());
        message.extend_from_slice(&0_u32.to_ne_bytes());
        message.extend_from_slice(&[AF_INET, 0, 0, 0]);
        message.extend_from_slice(attributes);
        self.socket.send(&message, 0)?;
        Ok(self.sequence)
    }

    /// Every connection tracked for IPv4.
    fn dump(&mut self, taken: impl Fn(&Tracked) -> bool) -> io::Result<Vec<Tracked>> {
        #[cfg(test)]
        if let StandIn::Fails(code) = KERNEL.get() {
            return Err(io::Error::from_raw_os_error(code));
        }
        let sequence = self.request(IPCTNL_MSG_CT_GET, NLM_F_DUMP, &[])?;
        let mut tracked = Vec::new();
        loop {
            let (received, _) = self.socket.recv_from_full()?;
            for (kind, sequence_of, body) in messages(&received)? {
                if sequence_of != sequence {
                    continue;
                }
                match kind {
                    NLMSG_DONE => return Ok(tracked),
                    NLMSG_ERROR => match error_of(body) {
                        0 => return Ok(tracked),
                        code => return Err(io::Error::from_raw_os_error(code)),
                    },
                    _ if kind == (NFNL_SUBSYS_CTNETLINK << 8) | IPCTNL_MSG_CT_NEW => {
                        if let Some(connection) = body.get(NFGENMSG..).and_then(tracked_of)
                            && taken(&connection)
                        {
                            tracked.push(connection);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    fn delete(&mut self, connection: &Tracked) -> io::Result<()> {
        let sequence = self.request(IPCTNL_MSG_CT_DELETE, NLM_F_ACK, &connection.names)?;
        loop {
            let (received, _) = self.socket.recv_from_full()?;
            for (kind, sequence_of, body) in messages(&received)? {
                if sequence_of == sequence && kind == NLMSG_ERROR {
                    return match error_of(body) {
                        0 => Ok(()),
                        code => Err(io::Error::from_raw_os_error(code)),
                    };
                }
            }
        }
    }
}

/// The messages of one read: each one's type, sequence number and body.
fn messages(received: &[u8]) -> io::Result<Vec<(u16, u32, &[u8])>> {
    let short = || io::Error::new(io::ErrorKind::InvalidData, "a short netlink message");
    let mut found = Vec::new();
    let mut at = 0;
    while at + NLMSG_HEADER <= received.len() {
        let length = usize::try_from(u32::from_ne_bytes(
            received[at..at + 4].try_into().map_err(|_| short())?,
        ))
        .map_err(|_| short())?;
        if length < NLMSG_HEADER || at + length > received.len() {
            return Err(short());
        }
        let kind = u16::from_ne_bytes(received[at + 4..at + 6].try_into().map_err(|_| short())?);
        let sequence =
            u32::from_ne_bytes(received[at + 8..at + 12].try_into().map_err(|_| short())?);
        found.push((kind, sequence, &received[at + NLMSG_HEADER..at + length]));
        at += length.next_multiple_of(4);
    }
    Ok(found)
}

/// The errno an error message carries, positive; 0 for an acknowledgement.
fn error_of(body: &[u8]) -> i32 {
    body.get(..4)
        .and_then(|code| code.try_into().ok())
        .map_or(libc::EIO, |code| i32::from_ne_bytes(code).saturating_neg())
}

/// The attributes of `body`: each one's type, its payload, and its whole
/// bytes, padded.
fn attributes(body: &[u8]) -> Vec<(u16, &[u8], &[u8])> {
    let mut found = Vec::new();
    let mut at = 0;
    while at + NLA_HEADER <= body.len() {
        let length = usize::from(u16::from_ne_bytes([body[at], body[at + 1]]));
        if length < NLA_HEADER || at + length > body.len() {
            break;
        }
        let kind = u16::from_ne_bytes([body[at + 2], body[at + 3]]) & NLA_TYPE_MASK;
        let padded = (at + length.next_multiple_of(4)).min(body.len());
        found.push((kind, &body[at + NLA_HEADER..at + length], &body[at..padded]));
        at = padded;
    }
    found
}

/// A connection read from a dump's message, when it is IPv4.
fn tracked_of(body: &[u8]) -> Option<Tracked> {
    let top = attributes(body);
    let (_, original, original_whole) = top.iter().find(|(kind, _, _)| *kind == CTA_TUPLE_ORIG)?;
    let (_, ip, _) = attributes(original)
        .into_iter()
        .find(|(kind, _, _)| *kind == CTA_TUPLE_IP)?;
    let ip = attributes(ip);
    let address = |wanted: u16| -> Option<Ipv4Addr> {
        let (_, value, _) = ip.iter().find(|(kind, _, _)| *kind == wanted)?;
        let octets: [u8; 4] = (*value).try_into().ok()?;
        Some(Ipv4Addr::from(octets))
    };
    let mut names = original_whole.to_vec();
    if let Some((_, _, zone)) = top.iter().find(|(kind, _, _)| *kind == CTA_ZONE) {
        names.extend_from_slice(zone);
    }
    Some(Tracked {
        source: address(CTA_IP_V4_SRC)?,
        destination: address(CTA_IP_V4_DST)?,
        names,
    })
}

#[cfg(test)]
#[path = "conntrack_tests.rs"]
mod tests;
