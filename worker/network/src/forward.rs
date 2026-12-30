//! Whether the host's own rules let what machines send out through its
//! forward path: read only, from the rules' text, and said in the log once,
//! and again only once what is read changes. The worker changes no rule of
//! the host's.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::Block;

pub use virtax_forward_path::Dropping;

/// What the host's rules do to what machines of `machines` send out, read
/// from `nft list ruleset` and from `iptables-legacy -S` where the host has
/// one: the first chain of the host's that drops it, if one does, as
/// virtax_forward_path judges it for the installer too. It is silent only
/// where a rule of the shape the lines give lets them out and back, reached
/// before anything that may drop them.
#[cfg(test)]
pub(crate) fn dropping(
    nft: Option<&str>,
    legacy: Option<&str>,
    machines: Block,
) -> Option<Dropping> {
    nft.and_then(|ruleset| in_nft(ruleset, machines))
        .or_else(|| legacy.and_then(|rules| in_legacy(rules, machines)))
}

fn in_nft(ruleset: &str, machines: Block) -> Option<Dropping> {
    virtax_forward_path::in_nft(ruleset, judged(machines)?)
}

fn in_legacy(rules: &str, machines: Block) -> Option<Dropping> {
    virtax_forward_path::in_iptables(rules, judged(machines)?).map(|dropping| Dropping {
        chain: String::from("iptables-legacy, chain FORWARD"),
        into: dropping.into,
    })
}

fn judged(machines: Block) -> Option<virtax_forward_path::Block> {
    virtax_forward_path::Block::new(machines.address(), machines.prefix())
}

/// The lines that let machines of `machines` through `dropping`, in
/// iptables' own words.
pub fn lines(dropping: &Dropping, machines: Block) -> String {
    let into = dropping.into.chain();
    format!(
        "iptables -I {into} -s {machines} -j ACCEPT; iptables -I {into} -d {machines} -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT"
    )
}

/// How long each program that reads the host's rules is given: one that
/// hangs (a lock held by another writer of rules) ends the read, not the
/// look of the host after it.
const READ_WITHIN: Duration = Duration::from_secs(3);

/// What one of the host's programs gave for its rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Read {
    /// The host has no such program: nothing of its rules to read.
    Absent,
    /// The program is there and gave nothing: refused, failed or hung.
    Failed,
    Rules(String),
}

/// Runs `program` with `arguments` for its standard output, within
/// `within`: one that runs longer is killed.
pub(crate) fn read(program: &str, arguments: &[&str], within: Duration) -> Read {
    use std::io::Read as _;
    let spawned = std::process::Command::new(program)
        .args(arguments)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Read::Absent,
        Err(_) => return Read::Failed,
    };
    let Some(mut stdout) = child.stdout.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return Read::Failed;
    };
    let reading = std::thread::spawn(move || {
        let mut text = String::new();
        stdout.read_to_string(&mut text).map(|_| text)
    });
    let deadline = Instant::now() + within;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            Ok(None) | Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    match (status, reading.join()) {
        (Some(status), Ok(Ok(text))) if status.success() => Read::Rules(text),
        _ => Read::Failed,
    }
}

/// What the worker keeps of its looks at the host's forward path: what it
/// last said, and what nft's ruleset gave at the generation it was read at,
/// which is read again only once the generation changes.
pub(crate) struct Looks(Mutex<Looked>);

#[derive(Default)]
struct Looked {
    said: Option<Option<Dropping>>,
    nft: Option<(u32, Option<Dropping>)>,
    dumps: u64,
}

impl Looks {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(Looked {
            said: None,
            nft: None,
            dumps: 0,
        }))
    }

    fn looked(&self) -> std::sync::MutexGuard<'_, Looked> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// How many times nft's whole ruleset was read.
    #[cfg(test)]
    pub(crate) fn dumps(&self) -> u64 {
        self.looked().dumps
    }
}

/// What this worker keeps of its looks at its host's forward path.
static LOOKS: Looks = Looks::new();

/// What the host's rules, read now, do to what machines of `machines` send
/// out, or None when a program the host has could not be read (it is busy,
/// or hung): the last word then stands. nft's ruleset is read again only
/// when its generation is not the one it was last read at; iptables-legacy's
/// rules of the filter table each time, as there is no such number for
/// them. Read only, with no lock of the network's held.
pub(crate) fn forward_path(looks: &Looks, machines: Block) -> Option<Option<Dropping>> {
    let generation = nft_generation();
    let kept = looks.looked().nft.clone();
    let nft = match (generation, kept) {
        (Some(now), Some((then, dropping))) if now == then => Some(dropping),
        _ => match read("nft", &["list", "ruleset"], READ_WITHIN) {
            Read::Absent => Some(None),
            Read::Failed => None,
            Read::Rules(ruleset) => {
                let dropping = in_nft(&ruleset, machines);
                let mut looked = looks.looked();
                looked.dumps += 1;
                looked.nft = generation.map(|generation| (generation, dropping.clone()));
                Some(dropping)
            }
        },
    };
    combined(
        nft,
        &read("iptables-legacy", &["-S"], READ_WITHIN),
        machines,
    )
}

/// What nft's ruleset (None: it could not be read) and iptables-legacy's
/// rules say together: the first chain that drops; None when either could
/// not be read, so that a busy or hung program never reads as rules that
/// drop nothing.
pub(crate) fn combined(
    nft: Option<Option<Dropping>>,
    legacy: &Read,
    machines: Block,
) -> Option<Option<Dropping>> {
    let nft = nft?;
    let legacy = match legacy {
        Read::Absent => None,
        Read::Failed => return None,
        Read::Rules(rules) => in_legacy(rules, machines),
    };
    Some(nft.or(legacy))
}

/// nf_tables' generation: a number the kernel moves on at every change of
/// its rules, iptables-nft's and Docker's among them, asked of it in one
/// netlink message. None where it cannot be asked.
pub(crate) fn nft_generation() -> Option<u32> {
    const NETLINK_NETFILTER: libc::c_int = 12;
    const NFNL_SUBSYS_NFTABLES: u16 = 10;
    const NFT_MSG_GETGEN: u16 = 16;
    const NFT_MSG_NEWGEN: u16 = 15;
    const NFTA_GEN_ID: u16 = 1;
    // SAFETY: socket has no memory preconditions; the descriptor is owned at once.
    let raw = unsafe {
        libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            NETLINK_NETFILTER,
        )
    };
    if raw < 0 {
        return None;
    }
    // SAFETY: raw is a descriptor just made and owned by nothing else.
    let socket = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(raw) };
    let fd = std::os::fd::AsRawFd::as_raw_fd(&socket);
    let timeout = libc::timeval {
        tv_sec: 1,
        tv_usec: 0,
    };
    // SAFETY: setsockopt reads the timeval it is given, which lives across the call.
    unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            (&raw const timeout).cast(),
            u32::try_from(size_of::<libc::timeval>()).ok()?,
        );
    }
    let kind = (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_GETGEN;
    let mut request = Vec::with_capacity(20);
    request.extend(20_u32.to_ne_bytes());
    request.extend(kind.to_ne_bytes());
    request.extend((libc::NLM_F_REQUEST as u16).to_ne_bytes());
    request.extend(1_u32.to_ne_bytes());
    request.extend(0_u32.to_ne_bytes());
    request.extend([libc::AF_UNSPEC as u8, 0, 0, 0]);
    // SAFETY: send reads the request's bytes, which live across the call.
    let sent = unsafe { libc::send(fd, request.as_ptr().cast(), request.len(), 0) };
    if usize::try_from(sent).ok() != Some(request.len()) {
        return None;
    }
    let mut answer = [0_u8; 512];
    // SAFETY: recv writes at most the buffer's length into it, which lives across the call.
    let got = unsafe { libc::recv(fd, answer.as_mut_ptr().cast(), answer.len(), 0) };
    let answer = answer.get(..usize::try_from(got).ok()?)?;
    let header = |at: usize| -> Option<u16> {
        Some(u16::from_ne_bytes(answer.get(at..at + 2)?.try_into().ok()?))
    };
    if header(4)? != (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_NEWGEN {
        return None;
    }
    let mut at = 20;
    while at + 4 <= answer.len() {
        let length = usize::from(header(at)?);
        let kind = header(at + 2)? & 0x3fff;
        if length < 4 {
            return None;
        }
        if kind == NFTA_GEN_ID && length >= 8 {
            return Some(u32::from_be_bytes(
                answer.get(at + 4..at + 8)?.try_into().ok()?,
            ));
        }
        at += (length + 3) & !3;
    }
    None
}

/// Reads the host's rules and says, once and again only after a change,
/// whether they drop what machines of `machines` send out. A read that
/// could not be made says nothing: the last word stands.
pub fn look_at_the_forward_path(machines: Block) {
    if let Some(now) = forward_path(&LOOKS, machines) {
        say(&LOOKS, now, machines);
    }
}

/// Says `now` of the host's forward path, unless it is what was last said:
/// a chain that drops, or that none does any more after one did. Whether
/// it said anything.
pub(crate) fn say(looks: &Looks, now: Option<Dropping>, machines: Block) -> bool {
    let mut looked = looks.looked();
    if looked.said.as_ref() == Some(&now) {
        return false;
    }
    let spoke = match &now {
        Some(dropping) => {
            tracing::warn!(
                chain = %dropping.chain,
                "the host's own rules drop what machines send out: a chain of the host's on the forward path drops by default and lets nothing of the machines' block ({machines}) through, as Docker or ufw leaves it, so machines reach nothing outside; the worker changes no rule of the host's; let them through: {}. Rules added so are gone at the host's next start unless kept (iptables-persistent, or the firewall's own files)",
                lines(dropping, machines)
            );
            true
        }
        None if looked.said.as_ref().is_some_and(Option::is_some) => {
            tracing::info!("the host's own rules no longer drop what machines send out");
            true
        }
        None => false,
    };
    looked.said = Some(now);
    spoke
}

#[cfg(test)]
#[path = "forward_tests.rs"]
mod tests;
