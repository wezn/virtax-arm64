use std::fmt;
use std::net::IpAddr;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct AddressBlock {
    network: IpAddr,
    prefix: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not an address block: {0}")]
pub struct NotABlock(String);

impl AddressBlock {
    pub fn contains(&self, address: IpAddr) -> bool {
        match (self.network, address) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(network) & mask == u32::from(address) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(network) & mask == u128::from(address) & mask
            }
            _ => false,
        }
    }

    pub fn network(&self) -> IpAddr {
        self.network
    }

    pub fn prefix(&self) -> u8 {
        self.prefix
    }

    pub fn within(&self, other: &AddressBlock) -> bool {
        other.prefix <= self.prefix && other.contains(self.network)
    }

    /// The block `text` names when its address is not the block's first, as
    /// one a cluster agreed before such a block was refused: its network.
    /// None for what is no block however read.
    pub fn network_of(text: &str) -> Option<Self> {
        let (address, prefix) = text.split_once('/')?;
        let address: IpAddr = address.parse().ok()?;
        let most = if address.is_ipv4() { 32 } else { 128 };
        let prefix = prefix.parse::<u8>().ok().filter(|prefix| *prefix <= most)?;
        let block = Self {
            network: address,
            prefix,
        };
        Some(Self {
            network: block.first(),
            prefix,
        })
    }

    fn first(&self) -> IpAddr {
        match self.network {
            IpAddr::V4(network) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                IpAddr::V4((u32::from(network) & mask).into())
            }
            IpAddr::V6(network) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                IpAddr::V6((u128::from(network) & mask).into())
            }
        }
    }

    pub fn addresses(&self) -> impl Iterator<Item = IpAddr> + use<> {
        let block = *self;
        let (first, count): (u128, u128) = match block.network {
            IpAddr::V4(network) => (
                u128::from(u32::from(network)),
                1u128 << (32 - u32::from(block.prefix)),
            ),
            IpAddr::V6(network) => (
                u128::from(network),
                1u128
                    .checked_shl(128 - u32::from(block.prefix))
                    .unwrap_or(u128::MAX),
            ),
        };
        (0..count).map(move |offset| match block.network {
            IpAddr::V4(_) => IpAddr::V4(u32::try_from(first + offset).unwrap_or(u32::MAX).into()),
            IpAddr::V6(_) => IpAddr::V6((first + offset).into()),
        })
    }
}

impl FromStr for AddressBlock {
    type Err = NotABlock;

    fn from_str(text: &str) -> Result<Self, NotABlock> {
        let wrong = || NotABlock(text.to_owned());
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (text, None),
        };
        let address: IpAddr = address.parse().map_err(|_| wrong())?;
        let most = match address {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        let prefix = match prefix {
            Some(prefix) => prefix.parse::<u8>().map_err(|_| wrong())?,
            None => most,
        };
        if prefix > most {
            return Err(wrong());
        }
        let block = Self {
            network: address,
            prefix,
        };
        if block.first() != address {
            return Err(wrong());
        }
        Ok(block)
    }
}

impl TryFrom<String> for AddressBlock {
    type Error = NotABlock;

    fn try_from(text: String) -> Result<Self, NotABlock> {
        text.parse()
    }
}

impl From<AddressBlock> for String {
    fn from(block: AddressBlock) -> Self {
        block.to_string()
    }
}

impl From<IpAddr> for AddressBlock {
    fn from(address: IpAddr) -> Self {
        Self {
            network: address,
            prefix: match address {
                IpAddr::V4(_) => 32,
                IpAddr::V6(_) => 128,
            },
        }
    }
}

impl fmt::Display for AddressBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.network, self.prefix)
    }
}

pub fn allowed(from: Option<&[AddressBlock]>, caller: IpAddr) -> bool {
    let caller = caller.to_canonical();
    from.is_none_or(|blocks| blocks.iter().any(|block| block.contains(caller)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(text: &str) -> AddressBlock {
        text.parse().unwrap()
    }

    #[test]
    fn a_block_holds_the_addresses_under_its_prefix() {
        let block = block("198.51.100.0/28");
        assert!(block.contains("198.51.100.15".parse().unwrap()));
        assert!(!block.contains("198.51.100.16".parse().unwrap()));
        assert_eq!(block.addresses().count(), 16);
    }

    #[test]
    fn a_single_address_is_a_block_of_one() {
        let one = block("198.51.100.3");
        assert_eq!(one.to_string(), "198.51.100.3/32");
        assert!(one.within(&block("198.51.100.0/28")));
        assert!(!block("198.51.100.0/24").within(&block("198.51.100.0/28")));
    }

    #[test]
    fn a_block_whose_address_is_not_its_first_is_refused() {
        assert!("198.51.100.3/28".parse::<AddressBlock>().is_err());
        assert!("198.51.100.0/33".parse::<AddressBlock>().is_err());
        assert!("nothing".parse::<AddressBlock>().is_err());
    }

    #[test]
    fn everyone_is_allowed_when_from_is_not_given() {
        let caller = "203.0.113.9".parse().unwrap();
        assert!(allowed(None, caller));
        assert!(allowed(Some(&[block("203.0.113.0/24")]), caller));
        assert!(!allowed(Some(&[block("192.0.2.0/24")]), caller));
        assert!(!allowed(Some(&[]), caller));
        assert!(allowed(
            Some(&[block("203.0.113.0/24")]),
            "::ffff:203.0.113.9".parse().unwrap()
        ));
    }
}
