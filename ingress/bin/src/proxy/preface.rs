use std::net::{IpAddr, SocketAddr};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ends {
    pub caller: SocketAddr,
    pub local: SocketAddr,
}

const SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";
const PROXY_COMMAND: u8 = 0x21;
const TCP_OVER_IPV4: u8 = 0x11;
const TCP_OVER_IPV6: u8 = 0x21;

pub fn proxy_header(ends: Ends) -> Vec<u8> {
    header(ends, None)
}

/// A header naming the caller as [`proxy_header`] does, with what this node
/// says of it in the field a control node believes it by.
pub fn vouched_header(ends: Ends, said: &[u8]) -> Vec<u8> {
    header(ends, Some(said))
}

fn header(ends: Ends, said: Option<&[u8]>) -> Vec<u8> {
    let caller = ends.caller.ip().to_canonical();
    let local = ends.local.ip().to_canonical();
    let mut header = Vec::with_capacity(SIGNATURE.len() + 4 + 36);
    header.extend_from_slice(&SIGNATURE);
    header.push(PROXY_COMMAND);
    match (caller, local) {
        (IpAddr::V4(caller), IpAddr::V4(local)) => {
            header.push(TCP_OVER_IPV4);
            header.extend_from_slice(&(12 + field(said)).to_be_bytes());
            header.extend_from_slice(&caller.octets());
            header.extend_from_slice(&local.octets());
        }
        (caller, local) => {
            header.push(TCP_OVER_IPV6);
            header.extend_from_slice(&(36 + field(said)).to_be_bytes());
            header.extend_from_slice(&v6(caller).octets());
            header.extend_from_slice(&v6(local).octets());
        }
    }
    header.extend_from_slice(&ends.caller.port().to_be_bytes());
    header.extend_from_slice(&ends.local.port().to_be_bytes());
    if let Some(said) = said {
        header.push(virtax_program::carried::VOUCHED);
        header.extend_from_slice(&length(said).to_be_bytes());
        header.extend_from_slice(said);
    }
    header
}

fn length(said: &[u8]) -> u16 {
    u16::try_from(said.len()).expect("a vouch is 40 bytes")
}

fn field(said: Option<&[u8]>) -> u16 {
    said.map_or(0, |said| 3 + length(said))
}

fn v6(address: IpAddr) -> std::net::Ipv6Addr {
    match address {
        IpAddr::V4(address) => address.to_ipv6_mapped(),
        IpAddr::V6(address) => address,
    }
}

/// What a control node vouches for of what a header names: the caller on
/// the very connection the header came on.
#[cfg(test)]
pub fn carried(named: &virtax_program::carried::Named) -> virtax_cluster::proof::Vouched {
    virtax_cluster::proof::Vouched::Carried {
        caller: named.caller,
        called: named.called,
        from: named.from,
        to: named.to,
    }
}

/// What a control node believes of a header, by `vouch`.
#[cfg(test)]
pub fn believing(vouch: virtax_cluster::proof::Vouch) -> virtax_program::carried::Believe {
    std::sync::Arc::new(
        move |named: &virtax_program::carried::Named, said: Option<&[u8]>| {
            said.is_some_and(|said| {
                vouch.holds(&carried(named), said, std::time::SystemTime::now())
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ipv4_caller_gets_the_short_header() {
        let header = proxy_header(Ends {
            caller: "203.0.113.9:50000".parse().unwrap(),
            local: "198.51.100.1:443".parse().unwrap(),
        });
        let mut expected = SIGNATURE.to_vec();
        expected.extend_from_slice(&[0x21, 0x11, 0, 12]);
        expected.extend_from_slice(&[203, 0, 113, 9, 198, 51, 100, 1]);
        expected.extend_from_slice(&[0xc3, 0x50, 0x01, 0xbb]);
        assert_eq!(header, expected);
    }

    #[test]
    fn mixed_families_are_written_as_ipv6() {
        let header = proxy_header(Ends {
            caller: "[2001:db8::1]:1".parse().unwrap(),
            local: "198.51.100.1:443".parse().unwrap(),
        });
        assert_eq!(&header[12..16], &[0x21, 0x21, 0, 36]);
        assert_eq!(header.len(), 16 + 36);
        assert_eq!(
            &header[32..48],
            &"::ffff:198.51.100.1"
                .parse::<std::net::Ipv6Addr>()
                .unwrap()
                .octets()
        );
    }

    fn key(text: &str) -> virtax_cluster::configuration::NodeKey {
        toml::Value::String(text.to_owned()).try_into().unwrap()
    }

    /// The caller a control node of `node_key` takes from what this node
    /// dialled to it: with `vouch`, as a copied API connection, or else with
    /// the header alone.
    async fn read_by_a_control_node(
        ends: Ends,
        vouch: Option<&virtax_cluster::proof::Vouch>,
        node_key: &str,
    ) -> std::io::Result<SocketAddr> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        let patience = std::time::Duration::from_secs(2);
        let dialled = match vouch {
            Some(vouch) => {
                super::super::machine::dial_vouched_within(at, None, ends, vouch, patience).await
            }
            None => {
                super::super::machine::dial_within(
                    at,
                    super::super::machine::Preface::Proxy(ends),
                    patience,
                )
                .await
            }
        };
        let _dialled = dialled.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let believe = believing(virtax_cluster::proof::Vouch::new(&key(node_key)));
        virtax_program::carried::carried(stream, &believe)
            .await
            .map(|carried| {
                use tonic::transport::server::Connected as _;
                carried.connect_info().remote_addr.unwrap()
            })
    }

    #[tokio::test]
    async fn a_control_node_takes_the_caller_a_vouched_header_names_and_no_other() {
        let vouch = virtax_cluster::proof::Vouch::new(&key("node"));
        for caller in ["203.0.113.9:50000", "[2001:db8::1]:1"] {
            let ends = Ends {
                caller: caller.parse().unwrap(),
                local: "198.51.100.1:443".parse().unwrap(),
            };
            assert_eq!(
                read_by_a_control_node(ends, Some(&vouch), "node")
                    .await
                    .unwrap(),
                ends.caller
            );
            // Not believed: the header is dropped and the caller is the peer.
            for (vouch, key) in [(Some(&vouch), "other"), (None, "node")] {
                let taken = read_by_a_control_node(ends, vouch, key).await.unwrap();
                assert_ne!(taken, ends.caller);
                assert!(taken.ip().is_loopback(), "{taken}");
            }
        }
    }

    #[test]
    fn a_vouch_heard_holds_for_no_other_connection() {
        let vouch = virtax_cluster::proof::Vouch::new(&key("node"));
        let believe = believing(vouch.clone());
        let named = virtax_program::carried::Named {
            caller: "203.0.113.9:50000".parse().unwrap(),
            called: "198.51.100.1:443".parse().unwrap(),
            from: "10.0.0.2:41000".parse().unwrap(),
            to: "10.0.0.1:7400".parse().unwrap(),
        };
        let said = vouch.of(&carried(&named), std::time::SystemTime::now());
        assert!(believe(&named, Some(&said)));
        let again = virtax_program::carried::Named {
            from: "10.0.0.2:41001".parse().unwrap(),
            ..named
        };
        assert!(
            !believe(&again, Some(&said)),
            "the same header on another connection"
        );
    }
}
