//! A machine's connections kept with its hibernation, in the hibernation's
//! own state, and put back at its wake as a move carries them.
//!
//! A vmm's state is its header ("virtax-s" and its version) and a protobuf
//! message, which every vmm reads skipping the fields it does not know. The
//! worker appends to it two fields of its own at tags no vmm uses: the
//! machine's connections, in the form a move carries them in, and the wall
//! time they were read at. A vmm of this build or the one before reads such a
//! state as it reads one without them; the storage server keeps the bytes as
//! they are given, and the cluster's record keeps nothing of them.

use std::time::{Duration, SystemTime};

use prost::Message;

use crate::proto as wire;
use crate::state::Saved;

/// The head of a vmm's state: its mark and its version, before the message.
const MARK: &[u8; 8] = b"virtax-s";
const HEAD: usize = MARK.len() + 4;

/// The worker's own fields, at tags far past any of the vmm's.
#[derive(Clone, PartialEq, Message)]
struct Kept {
    #[prost(message, optional, tag = "1000")]
    connections: Option<wire::Connections>,
    /// Milliseconds since the Unix epoch, as the worker's wall clock said.
    #[prost(uint64, tag = "1001")]
    at_unix_ms: u64,
}

/// `state` with `connections` read at `at` kept in it; none when `state` is
/// no vmm's state, or keeps connections already (they are never kept twice).
pub fn with_connections(
    state: &Saved,
    connections: &virtax_network::Connections,
    at: SystemTime,
) -> Option<Saved> {
    if !state.0.starts_with(MARK) || state.0.len() < HEAD || kept(state).is_some() {
        return None;
    }
    // Only a state of the version this build reads is added to: one of
    // another version is left as the vmm made it.
    if state.0[MARK.len()..HEAD] != virtax_vmm::saved::VERSION.to_le_bytes() {
        return None;
    }
    let at_unix_ms = at
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_millis()).ok())
        .unwrap_or(0);
    let mut bytes = state.0.clone();
    Kept {
        connections: Some(crate::peers::connections_to_wire(connections)),
        at_unix_ms,
    }
    .encode(&mut bytes)
    .expect("a Vec grows to hold the fields");
    Some(Saved(bytes))
}

/// The connections kept in `state` and when they were read; none when it
/// keeps none, as a state of a build before or of a capture never does.
pub fn kept(state: &Saved) -> Option<(virtax_network::Connections, SystemTime)> {
    let body = state.0.strip_prefix(MARK.as_slice())?.get(4..)?;
    let found = Kept::decode(body).ok()?;
    let connections = found.connections?;
    let at = SystemTime::UNIX_EPOCH + Duration::from_millis(found.at_unix_ms);
    Some((crate::peers::connections_of(&connections), at))
}

/// `state` without the connections the worker keeps in it: the vmm's own
/// part, as the vmm gave it.
pub fn without_connections(state: &Saved) -> Saved {
    let Some(body) = state
        .0
        .strip_prefix(MARK.as_slice())
        .and_then(|rest| rest.get(4..))
    else {
        return state.clone();
    };
    // The worker's fields are appended at the end, so the vmm's part is what
    // comes before the first of them.
    let mut at = 0;
    let mut vmms = body.len();
    while at < body.len() {
        let start = at;
        let Some((tag, wire)) = key(body, &mut at) else {
            return state.clone();
        };
        if tag == u64::from(CONNECTIONS) || tag == u64::from(AT) {
            vmms = start;
            break;
        }
        if skip(body, &mut at, wire).is_none() {
            return state.clone();
        }
    }
    let mut bytes = state.0[..HEAD].to_vec();
    bytes.extend_from_slice(&body[..vmms]);
    Saved(bytes)
}

/// The worker's fields' tags, as in [`Kept`].
const CONNECTIONS: u32 = 1000;
const AT: u32 = 1001;

/// A field's key at `at` in `body`: its tag and its wire type.
fn key(body: &[u8], at: &mut usize) -> Option<(u64, u8)> {
    let key = varint(body, at)?;
    Some((key >> 3, u8::try_from(key & 7).ok()?))
}

fn varint(body: &[u8], at: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *body.get(*at)?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

/// Moves `at` past a field's value of wire type `wire`.
fn skip(body: &[u8], at: &mut usize, wire: u8) -> Option<()> {
    let length = match wire {
        0 => {
            varint(body, at)?;
            return Some(());
        }
        1 => 8,
        2 => usize::try_from(varint(body, at)?).ok()?,
        5 => 4,
        _ => return None,
    };
    *at = at.checked_add(length).filter(|end| *end <= body.len())?;
    Some(())
}

/// What a wake on the worker the machine slept on carries back of what its
/// hibernation's `state` keeps, at `now`: the connections kept, each aged by
/// the sleep ([`aged`]), an outside flow lasting `lasts`; none when it keeps
/// none. A clock that went back meanwhile counts no sleep.
pub fn at_wake(
    state: &Saved,
    now: SystemTime,
    lasts: Duration,
) -> Option<virtax_network::Connections> {
    let (connections, at) = kept(state)?;
    let slept = now.duration_since(at).unwrap_or_default();
    Some(aged(connections, slept, lasts))
}

/// What of `connections` is still the machine's own at its wake, and how
/// many were left out: the flows of `addresses` alone, which it has now; and
/// of its public flows those whose port still points at it there
/// (`publishes`). A net taken off or changed while it slept, whose address
/// another machine may have, or a port pointed elsewhere, puts nothing back.
pub fn still_its_own(
    connections: virtax_network::Connections,
    addresses: &[std::net::Ipv4Addr],
    publishes: impl Fn(&virtax_network::Flow) -> bool,
    points: impl Fn(&virtax_network::Flow, std::net::SocketAddrV4) -> bool,
) -> (virtax_network::Connections, usize) {
    let before = connections.public.len() + connections.outside.len();
    let public: Vec<_> = connections
        .public
        .into_iter()
        .filter(|public| addresses.contains(&public.flow.machine) && publishes(&public.flow))
        // The public port its answers left under may point at another
        // machine now (one port of the machine's published through two):
        // its answers then go back through the ingress node, which learns
        // them again, and never leave under another machine's port.
        .map(|mut public| {
            if public
                .answers
                .is_some_and(|answers| !points(&public.flow, answers))
            {
                public.answers = None;
            }
            public
        })
        .collect();
    let outside: Vec<_> = connections
        .outside
        .into_iter()
        .filter(|outside| addresses.contains(&outside.flow.machine))
        .collect();
    let left_out = before - public.len() - outside.len();
    (virtax_network::Connections { public, outside }, left_out)
}

/// `connections` as they are `slept` later, the machine having sent nothing
/// meanwhile: each outside flow idle for that much longer, and a flow left on
/// another worker with that much less of its time; one whose time ran out is
/// not among them. A public flow has no time of its own on a worker, as while
/// the machine is awake: how long it lives is the ingress node's own bound,
/// which keeps or forgets it there whatever the sleep, so it is kept here as
/// it was, and the ingress decides.
pub fn aged(
    connections: virtax_network::Connections,
    slept: Duration,
    lasts: Duration,
) -> virtax_network::Connections {
    let outside = connections
        .outside
        .into_iter()
        .filter_map(|mut flow| {
            flow.idle = flow.idle.saturating_add(slept);
            if flow.idle >= lasts {
                return None;
            }
            if let Some(left) = flow.left {
                flow.left = Some(left.checked_sub(slept).filter(|left| !left.is_zero())?);
            }
            Some(flow)
        })
        .collect();
    virtax_network::Connections {
        public: connections.public,
        outside,
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use super::*;

    fn flow(other_port: u16) -> virtax_network::Flow {
        virtax_network::Flow {
            machine: Ipv4Addr::new(10, 64, 0, 8),
            machine_port: 7001,
            other: Ipv4Addr::new(203, 0, 113, 7),
            other_port,
            transport: virtax_network::Transport::Tcp,
        }
    }

    fn connections() -> virtax_network::Connections {
        virtax_network::Connections {
            public: vec![virtax_network::PublicFlow {
                flow: flow(51000),
                ingress: Ipv4Addr::new(192, 168, 0, 20),
                answers: Some(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 9), 443)),
            }],
            outside: vec![
                virtax_network::OutsideFlow {
                    flow: flow(443),
                    card_of: Ipv4Addr::new(192, 168, 0, 10),
                    idle: Duration::from_secs(5),
                    left: None,
                },
                virtax_network::OutsideFlow {
                    flow: flow(444),
                    card_of: Ipv4Addr::new(192, 168, 0, 11),
                    idle: Duration::ZERO,
                    left: Some(Duration::from_secs(600)),
                },
            ],
        }
    }

    fn a_vmms_state() -> (virtax_vmm::proto::saved::State, Saved) {
        let state = virtax_vmm::proto::saved::State {
            cpus: 2,
            memory: 1 << 30,
            owed: vec![3],
            ..Default::default()
        };
        let bytes = virtax_vmm::saved::encode(&state);
        (state, Saved(bytes))
    }

    /// A state with connections kept in it is read by a vmm as the state it
    /// was, and gives back the connections and when they were read.
    #[test]
    fn connections_kept_in_a_state_come_back_and_the_vmm_reads_the_state_as_it_was() {
        let (state, saved) = a_vmms_state();
        let at = SystemTime::UNIX_EPOCH + Duration::from_millis(1_766_900_000_123);
        let with = with_connections(&saved, &connections(), at).expect("a vmm's state");
        assert_eq!(
            virtax_vmm::saved::decode(&with.0),
            Ok(state),
            "the vmm reads it as it was"
        );
        assert_eq!(kept(&with), Some((connections(), at)));
        assert_eq!(kept(&saved), None, "a state without them keeps none");
        assert_eq!(
            with_connections(&with, &connections(), at),
            None,
            "never kept twice"
        );
        assert_eq!(
            with_connections(&Saved(b"not a state".to_vec()), &connections(), at),
            None
        );
        let mut later = saved.0.clone();
        later[MARK.len()..HEAD].copy_from_slice(&(virtax_vmm::saved::VERSION + 1).to_le_bytes());
        assert_eq!(
            with_connections(&Saved(later), &connections(), at),
            None,
            "a state of a version this build does not read is left as it is"
        );
        assert_eq!(
            without_connections(&with),
            saved,
            "the vmm's part, as it gave it"
        );
        assert_eq!(
            without_connections(&saved),
            saved,
            "a state with none is as it is"
        );
    }

    /// A wake carries back what the state keeps, aged by the time since it
    /// was kept; a state that keeps nothing carries nothing, and a clock that
    /// went back counts no sleep.
    #[test]
    fn a_wake_carries_back_what_the_state_keeps_aged_by_the_sleep() {
        let (_, saved) = a_vmms_state();
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_766_900_000);
        let lasts = Duration::from_secs(3600);
        let with = with_connections(&saved, &connections(), at).expect("a vmm's state");
        let woken = at_wake(&with, at + Duration::from_secs(60), lasts).expect("kept");
        assert_eq!(woken, aged(connections(), Duration::from_secs(60), lasts));
        assert_eq!(woken.outside[0].idle, Duration::from_secs(65));
        assert_eq!(
            at_wake(&with, at - Duration::from_secs(30), lasts),
            Some(connections()),
            "a clock that went back"
        );
        assert_eq!(at_wake(&saved, at, lasts), None, "nothing kept");
    }

    /// Only what is still the machine's own is put back: a flow of an
    /// address it no longer has, or a public flow whose port no longer points
    /// at it, is left out and counted.
    #[test]
    fn only_the_flows_of_its_addresses_now_and_its_ports_now_are_put_back() {
        let x = Ipv4Addr::new(10, 64, 0, 8);
        let y = Ipv4Addr::new(10, 64, 0, 9);
        let (kept, left_out) = still_its_own(connections(), &[y], |_| true, |_, _| true);
        assert_eq!(
            kept,
            virtax_network::Connections::default(),
            "kept with {x}, woken with {y} alone"
        );
        assert_eq!(left_out, 3);
        let (kept, left_out) = still_its_own(connections(), &[x], |_| false, |_, _| true);
        assert!(kept.public.is_empty(), "its port points elsewhere now");
        assert_eq!(kept.outside, connections().outside);
        assert_eq!(left_out, 1);
        let (kept, left_out) = still_its_own(connections(), &[x], |_| true, |_, _| true);
        assert_eq!(kept, connections());
        assert_eq!(left_out, 0);
    }

    /// A kept public flow whose answers left under a public port that now
    /// points at another machine is put back with no such port: its answers
    /// go back through the ingress node, which learns them again.
    #[test]
    fn a_kept_public_flow_s_answers_never_leave_under_a_port_pointed_elsewhere() {
        let x = Ipv4Addr::new(10, 64, 0, 8);
        let (kept, left_out) = still_its_own(connections(), &[x], |_| true, |_, _| false);
        assert_eq!(left_out, 0, "the flow itself stays");
        assert_eq!(kept.public.len(), 1);
        assert_eq!(kept.public[0].answers, None);
        assert_eq!(kept.public[0].flow, connections().public[0].flow);
        let (kept, _) = still_its_own(connections(), &[x], |_| true, |_, _| true);
        assert_eq!(
            kept.public[0].answers,
            connections().public[0].answers,
            "still its own"
        );
    }

    /// Put back after a sleep, an outside flow is idle for the sleep longer
    /// and one left elsewhere has that much less of its time; one whose time
    /// ran out is not put back; a public flow is, whatever the sleep.
    #[test]
    fn a_sleep_ages_the_outside_flows_and_leaves_the_public_ones() {
        let lasts = Duration::from_secs(3600);
        let after = aged(connections(), Duration::from_secs(60), lasts);
        assert_eq!(after.public, connections().public);
        assert_eq!(after.outside[0].idle, Duration::from_secs(65));
        assert_eq!(after.outside[1].left, Some(Duration::from_secs(540)));
        let long = aged(connections(), Duration::from_secs(3595), lasts);
        assert_eq!(
            long.public,
            connections().public,
            "public flows whatever the sleep"
        );
        assert!(
            long.outside.is_empty(),
            "both outside flows' time ran out: {:?}",
            long.outside
        );
    }
}
