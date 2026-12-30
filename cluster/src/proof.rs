use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;

use crate::configuration::NodeKey;

const METADATA: &str = "authorization";

#[derive(Clone, Debug, Default)]
pub struct NodeProof(Option<MetadataValue<Ascii>>);

/// Why a node key that was set cannot be a call's proof: a node with it does
/// not start, rather than run without proof. The key itself is never said.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "the configuration's node key cannot be carried as a call's proof: it holds a character no call's header can carry, such as a line's end"
)]
pub struct Unprovable;

impl NodeProof {
    /// The proof a node carries and checks: none when no key is set; a key
    /// that is set is never dropped, and one that no call can carry is
    /// refused.
    pub fn new(key: Option<&NodeKey>) -> Result<Self, Unprovable> {
        match key {
            None => Ok(Self(None)),
            Some(key) => format!("Bearer {}", key.expose())
                .parse()
                .map(|proof| Self(Some(proof)))
                .map_err(|_| Unprovable),
        }
    }

    pub fn carry(&self) -> Carry {
        Carry(self.0.clone())
    }

    pub fn check(&self) -> Check {
        Check(self.0.clone())
    }
}

#[derive(Clone, Debug)]
pub struct Carry(Option<MetadataValue<Ascii>>);

impl Interceptor for Carry {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(proof) = &self.0 {
            request.metadata_mut().insert(METADATA, proof.clone());
        }
        Ok(request)
    }
}

#[derive(Clone, Debug)]
pub struct Check(Option<MetadataValue<Ascii>>);

impl Interceptor for Check {
    fn call(&mut self, request: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let Some(expected) = &self.0 else {
            return Ok(request);
        };
        // Compared in time that does not hang on where the two differ.
        let carried = request.metadata().get(METADATA).is_some_and(|given| {
            use subtle::ConstantTimeEq as _;
            bool::from(given.as_bytes().ct_eq(expected.as_bytes()))
        });
        match carried {
            true => Ok(request),
            false => Err(tonic::Status::permission_denied(
                "the call does not carry the cluster's node key",
            )),
        }
    }
}

/// How long what a node says of a caller holds after it was said: a
/// [`Vouch`] older, or this far ahead of the clock, is not believed.
pub const VOUCHED_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// What a node of the cluster vouches for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Vouched {
    /// A caller an ingress node carries to a control node: the caller and
    /// the address it called, as the header names them, and the copied
    /// connection's own ends, from the ingress node to the control node. A
    /// vouch for one connection holds for no other.
    Carried {
        caller: std::net::SocketAddr,
        called: std::net::SocketAddr,
        from: std::net::SocketAddr,
        to: std::net::SocketAddr,
    },
    /// The browser a console asks for.
    Browser(std::net::IpAddr),
}

fn octets(address: std::net::IpAddr) -> [u8; 16] {
    match address.to_canonical() {
        std::net::IpAddr::V4(address) => address.to_ipv6_mapped().octets(),
        std::net::IpAddr::V6(address) => address.octets(),
    }
}

impl Vouched {
    fn said(&self, mac: &mut hmac::Hmac<sha2::Sha256>) {
        use hmac::Mac as _;
        match self {
            Self::Carried {
                caller,
                called,
                from,
                to,
            } => {
                mac.update(b"virtax carried\0");
                for end in [caller, called, from, to] {
                    mac.update(&octets(end.ip()));
                    mac.update(&end.port().to_be_bytes());
                }
            }
            Self::Browser(browser) => {
                mac.update(b"virtax browser\0");
                mac.update(&octets(*browser));
            }
        }
    }
}

/// What a node of the cluster says of a caller, so that a control node
/// believes it only from a node: the time it was said, and a MAC keyed with
/// the node key over what it says ([`Vouched`]) and that time. The key itself
/// is never carried, and a vouch heard is good for nothing but the same
/// caller, said the same way, within [`VOUCHED_WITHIN`].
#[derive(Clone)]
pub struct Vouch(Vec<u8>);

/// How long a vouch is: 8 bytes of the time, 32 of the MAC.
pub const VOUCH_LENGTH: usize = 8 + 32;

impl std::fmt::Debug for Vouch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Vouch")
    }
}

fn seconds(now: std::time::SystemTime) -> u64 {
    now.duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

impl Vouch {
    pub fn new(key: &NodeKey) -> Self {
        Self(key.expose().as_bytes().to_vec())
    }

    fn mac(&self, vouched: &Vouched, at: u64) -> [u8; 32] {
        use hmac::{KeyInit, Mac};
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&self.0)
            .expect("HMAC takes a key of any length");
        vouched.said(&mut mac);
        mac.update(&at.to_be_bytes());
        mac.finalize().into_bytes().into()
    }

    /// What this node says of `vouched` at `now`.
    pub fn of(&self, vouched: &Vouched, now: std::time::SystemTime) -> [u8; VOUCH_LENGTH] {
        let at = seconds(now);
        let mut said = [0; VOUCH_LENGTH];
        said[..8].copy_from_slice(&at.to_be_bytes());
        said[8..].copy_from_slice(&self.mac(vouched, at));
        said
    }

    /// Whether `said` is what a node of the cluster said of `vouched`,
    /// within [`VOUCHED_WITHIN`] of `now`.
    pub fn holds(&self, vouched: &Vouched, said: &[u8], now: std::time::SystemTime) -> bool {
        self.judge(vouched, said, now) == Judged::Holds
    }

    /// What `said` is of `vouched` at `now`: its MAC is judged first, so
    /// that a node whose clock is off is told apart from a vouch no node
    /// made.
    pub fn judge(&self, vouched: &Vouched, said: &[u8], now: std::time::SystemTime) -> Judged {
        use subtle::ConstantTimeEq as _;
        let Some((at, mac)) = said.split_first_chunk::<8>() else {
            return Judged::Not;
        };
        if mac.len() != 32 {
            return Judged::Not;
        }
        let at = u64::from_be_bytes(*at);
        if !bool::from(self.mac(vouched, at).ct_eq(mac)) {
            return Judged::Not;
        }
        let now = seconds(now);
        match now.abs_diff(at) > VOUCHED_WITHIN.as_secs() {
            true => Judged::Off {
                ahead: i64::try_from(at)
                    .unwrap_or(i64::MAX)
                    .saturating_sub(i64::try_from(now).unwrap_or(i64::MAX)),
            },
            false => Judged::Holds,
        }
    }
}

/// What a vouch is when it is judged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Judged {
    /// A node of the cluster said it, within [`VOUCHED_WITHIN`].
    Holds,
    /// A node of the cluster said it, but its clock and this one's are
    /// further apart than [`VOUCHED_WITHIN`]: `ahead` seconds, behind when
    /// negative.
    Off { ahead: i64 },
    /// No node of the cluster said it of this.
    Not,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(text: &str) -> NodeKey {
        toml::Value::String(text.to_owned()).try_into().unwrap()
    }

    #[test]
    fn a_call_carrying_the_key_passes_and_one_without_it_is_refused() {
        let proof = NodeProof::new(Some(&key("node"))).expect("a key a call can carry");
        let carried = proof.carry().call(tonic::Request::new(())).unwrap();
        assert!(proof.check().call(carried).is_ok());
        let other = NodeProof::new(Some(&key("other")))
            .expect("a key a call can carry")
            .carry()
            .call(tonic::Request::new(()))
            .unwrap();
        assert_eq!(
            proof.check().call(other).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        assert!(proof.check().call(tonic::Request::new(())).is_err());
    }

    /// A node key that was set is never dropped: one no call can carry is
    /// refused, in words that name its fault and not the key; any key a
    /// header carries, the installer's 64 hex characters among them, is
    /// taken.
    #[test]
    fn a_node_key_no_call_can_carry_is_refused_and_every_other_is_taken() {
        for unprovable in ["node\n", "no\rde", "no\u{7}de"] {
            let refused = NodeProof::new(Some(&key(unprovable))).expect_err("refused");
            let said = refused.to_string();
            assert!(
                said.contains("cannot be carried as a call's proof"),
                "{said}"
            );
            assert!(
                !said.contains("node\n") && !said.contains("no\rde"),
                "{said}"
            );
        }
        for taken in [
            "nöde",
            "node key",
            "no\tde",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ] {
            let proof = NodeProof::new(Some(&key(taken))).expect("taken");
            let carried = proof.carry().call(tonic::Request::new(())).unwrap();
            assert!(proof.check().call(carried).is_ok(), "{taken:?}");
            assert!(
                proof.check().call(tonic::Request::new(())).is_err(),
                "{taken:?}: a call without it is refused"
            );
        }
        assert!(
            NodeProof::new(None)
                .expect("no key")
                .check()
                .call(tonic::Request::new(()))
                .is_ok(),
            "a configuration that names no key runs without proof"
        );
    }

    #[test]
    fn a_vouch_holds_for_what_it_says_within_its_time_and_from_the_key_alone() {
        let vouch = Vouch::new(&key("node"));
        let at = |text: &str| -> std::net::SocketAddr { text.parse().unwrap() };
        let carried = Vouched::Carried {
            caller: at("203.0.113.9:50000"),
            called: at("198.51.100.1:443"),
            from: at("10.0.0.2:41000"),
            to: at("10.0.0.1:7400"),
        };
        let now = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
        let said = vouch.of(&carried, now);
        assert!(vouch.holds(&carried, &said, now));
        assert!(vouch.holds(&carried, &said, now + VOUCHED_WITHIN));
        assert!(!vouch.holds(
            &carried,
            &said,
            now + VOUCHED_WITHIN + std::time::Duration::from_secs(1)
        ));
        assert_eq!(
            vouch.judge(&carried, &said, now + std::time::Duration::from_secs(100)),
            Judged::Off { ahead: -100 },
            "a node 100 s behind this one"
        );
        assert_eq!(
            Vouch::new(&key("other")).judge(
                &carried,
                &said,
                now + std::time::Duration::from_secs(100)
            ),
            Judged::Not,
            "another's key is no node's, whatever its time"
        );
        assert!(!Vouch::new(&key("other")).holds(&carried, &said, now));
        assert!(!vouch.holds(&carried, &said[..VOUCH_LENGTH - 1], now));
        let Vouched::Carried {
            caller,
            called,
            from,
            to,
        } = carried
        else {
            unreachable!()
        };
        for other in [
            Vouched::Carried {
                caller: at("203.0.113.10:50000"),
                called,
                from,
                to,
            },
            Vouched::Carried {
                caller: at("203.0.113.9:50001"),
                called,
                from,
                to,
            },
            Vouched::Carried {
                caller,
                called: at("198.51.100.2:443"),
                from,
                to,
            },
            Vouched::Carried {
                caller,
                called,
                from: at("10.0.0.2:41001"),
                to,
            },
            Vouched::Carried {
                caller,
                called,
                from,
                to: at("10.0.0.3:7400"),
            },
            Vouched::Browser(caller.ip()),
        ] {
            assert!(!vouch.holds(&other, &said, now), "{other:?}");
        }
        let mut later = said;
        later[7] ^= 1;
        assert!(!vouch.holds(&carried, &later, now));
        assert!(!said.windows(4).any(|part| part == b"node"));
        let browser = Vouched::Browser("::ffff:203.0.113.9".parse().unwrap());
        assert!(vouch.holds(
            &Vouched::Browser("203.0.113.9".parse().unwrap()),
            &vouch.of(&browser, now),
            now
        ));
    }
}
