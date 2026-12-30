use std::fmt;

use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize)]
#[serde(transparent)]
pub struct NodeName(String);

impl NodeName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for NodeName {
    fn from(name: String) -> Self {
        Self(name)
    }
}

impl fmt::Display for NodeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize)]
#[serde(transparent)]
pub struct NodeAddress(String);

impl NodeAddress {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for NodeAddress {
    fn from(name: String) -> Self {
        Self(name)
    }
}

impl fmt::Display for NodeAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
    pub name: NodeName,
    pub at: NodeAddress,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ingress {
    pub name: NodeName,
    pub at: NodeAddress,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    pub name: NodeName,
    pub at: NodeAddress,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Learner {
    Ingress(Ingress),
    Worker(Worker),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    Control(Control),
    Learner(Learner),
}

impl Node {
    pub fn name(&self) -> &NodeName {
        match self {
            Self::Control(Control { name, .. })
            | Self::Learner(
                Learner::Ingress(Ingress { name, .. }) | Learner::Worker(Worker { name, .. }),
            ) => name,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Serving;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Draining;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Drained;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Membership {
    Serving(Serving),
    Draining(Draining),
    Drained(Drained),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member<At = Membership> {
    pub node: Learner,
    pub membership: At,
}

/// The address a node at `at` is known by, which it connects to the
/// control nodes from: `at` itself when it is an address, or the lowest
/// IPv4 address the name resolves to now. None when a name resolves to no
/// IPv4 address.
pub async fn known_by(at: &str) -> Option<std::net::IpAddr> {
    if let Ok(address) = at.parse::<std::net::IpAddr>() {
        return Some(address.to_canonical());
    }
    tokio::net::lookup_host((at, 0))
        .await
        .ok()?
        .filter_map(|found| match found.ip().to_canonical() {
            std::net::IpAddr::V4(address) => Some(address),
            std::net::IpAddr::V6(_) => None,
        })
        .min()
        .map(std::net::IpAddr::V4)
}

#[cfg(test)]
mod known_by_tests {
    #[tokio::test]
    async fn an_address_is_itself_and_a_name_its_lowest_ipv4_address() {
        assert_eq!(
            super::known_by("10.0.0.2").await,
            Some("10.0.0.2".parse().unwrap())
        );
        assert_eq!(
            super::known_by("::ffff:10.0.0.2").await,
            Some("10.0.0.2".parse().unwrap())
        );
        assert_eq!(
            super::known_by("localhost").await,
            Some("127.0.0.1".parse().unwrap())
        );
        assert_eq!(super::known_by("no-such-name.invalid").await, None);
    }
}
