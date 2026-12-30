//! Whether a host's own forward path lets what machines send out through it,
//! and their answers back in, read from the rules' text alone: as
//! `iptables -S` says them, and as `nft list ruleset` does. The installer,
//! before machines run, and the worker, in its log, both ask it here, so that
//! the two say the same.
//!
//! It says nothing only where the host drops forwarded packets by default and
//! a rule of the shape they advise lets the machines out and back, reached
//! before anything that may drop them. Of anything else it says that the host
//! drops them: a warning repeated on an odd rule set that works costs a line,
//! and a silence costs machines without a network.

use std::net::Ipv4Addr;

#[cfg(test)]
mod tests;

/// A block of IPv4 addresses: its first address and its prefix's length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Block {
    first: u32,
    length: u8,
}

impl Block {
    /// The block of `length` bits that holds `address`; none past 32.
    pub fn new(address: Ipv4Addr, length: u8) -> Option<Self> {
        (length <= 32).then(|| Self {
            first: u32::from(address) & mask(length),
            length,
        })
    }

    /// A block as the rules write it: `10.64.0.0/10`, or an address alone.
    pub fn parse(text: &str) -> Option<Self> {
        let (address, length) = text.split_once('/').unwrap_or((text, "32"));
        Self::new(address.parse().ok()?, length.parse().ok()?)
    }

    /// Whether this block is every address there is.
    fn every(self) -> bool {
        self.length == 0
    }

    /// Whether every address of `other` is in this block.
    fn holds(self, other: Self) -> bool {
        self.length <= other.length && other.first & mask(self.length) == self.first
    }
}

fn mask(length: u8) -> u32 {
    u32::MAX.checked_shl(32 - u32::from(length)).unwrap_or(0)
}

/// A chain of the host's that drops what machines send out, and the chain
/// to give the lines that let them through in: Docker's own for the host's
/// rules when the host has it, since Docker keeps what is put there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dropping {
    /// The chain, as its rules name it: `chain FORWARD`, or
    /// `table ip filter, chain FORWARD`.
    pub chain: String,
    pub into: Into,
}

/// The chain the lines that let the machines through go in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Into {
    /// Docker's chain for the host's own rules, which Docker keeps.
    DockerUser,
    /// The FORWARD chain itself.
    Forward,
}

impl Into {
    /// The chain's name, as iptables writes it.
    pub const fn chain(self) -> &'static str {
        match self {
            Self::DockerUser => DOCKER_USER,
            Self::Forward => "FORWARD",
        }
    }
}

/// What one rule does to the machines' packets, as far as its shape says.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Rule {
    /// It accepts every packet the machines send out, and nothing else
    /// decides: a source of a block that holds theirs.
    Out,
    /// It accepts every answer to them: a destination of a block that holds
    /// theirs, alone or with the connection's state, or the state alone.
    Back,
    /// It accepts every packet, whatever it is.
    Every,
    /// It accepts some packets and drops none.
    SomeAccepted,
    /// It goes on in the chain named, and comes back after.
    Jump(String),
    /// It ends the chain, as a bare return does.
    Return,
    /// Anything else: it may drop the machines' packets.
    Other,
}

/// How far a walk of the forward path got.
#[derive(Default)]
struct Walked {
    out: bool,
    back: bool,
}

impl Walked {
    fn through(&self) -> bool {
        self.out && self.back
    }
}

/// Where a walk of one chain ended.
enum Ended {
    /// At its end or at a return: the walk goes on after the jump to it.
    Returned,
    /// At a rule that may drop the machines' packets, or once they are let
    /// through both ways: nothing after it is read.
    There,
}

/// Walks `rules` in order, going into Docker's chain for the host's rules
/// where they jump to it, until the machines are let through both ways or a
/// rule may drop them first.
fn walk(rules: &[Rule], docker: &[Rule], walked: &mut Walked) -> Ended {
    for rule in rules {
        match rule {
            Rule::Out => walked.out = true,
            Rule::Back => walked.back = true,
            Rule::Every => {
                walked.out = true;
                walked.back = true;
            }
            Rule::SomeAccepted => {}
            Rule::Jump(chain) if chain == DOCKER_USER => {
                if let Ended::There = walk(docker, &[], walked) {
                    return Ended::There;
                }
            }
            Rule::Return => return Ended::Returned,
            Rule::Jump(_) | Rule::Other => return Ended::There,
        }
        if walked.through() {
            return Ended::There;
        }
    }
    Ended::Returned
}

const DOCKER_USER: &str = "DOCKER-USER";

fn into(docker: bool) -> Into {
    match docker {
        true => Into::DockerUser,
        false => Into::Forward,
    }
}

/// What the rules of `iptables -S` (of the filter table, or of its FORWARD
/// and DOCKER-USER chains) do to what machines of `machines` send out: the
/// FORWARD chain when it drops by default and does not let them through
/// both ways, before anything else that may drop them, in a rule of the
/// shape the lines give.
pub fn in_iptables(rules: &str, machines: Block) -> Option<Dropping> {
    let lines: Vec<&str> = rules.lines().map(str::trim).collect();
    if !lines.contains(&"-P FORWARD DROP") {
        return None;
    }
    let chain = |name: &str| -> Vec<Rule> {
        lines
            .iter()
            .filter_map(|line| {
                let mut words = line.split_whitespace();
                (words.next() == Some("-A") && words.next() == Some(name))
                    .then(|| iptables_rule(&words.collect::<Vec<_>>(), machines))
            })
            .collect()
    };
    let mut walked = Walked::default();
    walk(&chain("FORWARD"), &chain(DOCKER_USER), &mut walked);
    (!walked.through()).then(|| Dropping {
        chain: String::from("chain FORWARD"),
        into: into(lines.contains(&"-N DOCKER-USER")),
    })
}

fn iptables_rule(words: &[&str], machines: Block) -> Rule {
    let holds = |block: &str| Block::parse(block).is_some_and(|block| block.holds(machines));
    let every = |block: &str| Block::parse(block).is_some_and(Block::every);
    let state = |state: &str| matches!(state, "RELATED,ESTABLISHED" | "ESTABLISHED,RELATED");
    match words {
        ["-j", "ACCEPT"] => Rule::Every,
        ["-s" | "-d", block, "-j", "ACCEPT"] if every(block) => Rule::Every,
        ["-s", block, "-j", "ACCEPT"] if holds(block) => Rule::Out,
        ["-d", block, "-j", "ACCEPT"] if holds(block) => Rule::Back,
        [
            "-d",
            block,
            "-m",
            "conntrack",
            "--ctstate",
            ctstate,
            "-j",
            "ACCEPT",
        ] if holds(block) && state(ctstate) => Rule::Back,
        ["-m", "conntrack", "--ctstate", ctstate, "-j", "ACCEPT"] if state(ctstate) => Rule::Back,
        ["-j", "RETURN"] => Rule::Return,
        ["-j", chain] if !matches!(*chain, "DROP" | "REJECT" | "RETURN" | "ACCEPT") => {
            Rule::Jump((*chain).to_owned())
        }
        [.., "-j", "ACCEPT"] => Rule::SomeAccepted,
        _ => Rule::Other,
    }
}

/// What `nft list ruleset` does to what machines of `machines` send out: the
/// first base chain on the forward hook, in a table of the families that see
/// IPv4 and not one of the worker's own, that drops by default and does not
/// let them through both ways, before anything else that may drop them, in
/// a rule of the shape the lines give (as iptables-nft writes them, or by
/// hand).
pub fn in_nft(ruleset: &str, machines: Block) -> Option<Dropping> {
    ruleset
        .split("\ntable ")
        .map(|table| table.trim_start_matches("table "))
        .find_map(|table| in_nft_table(table, machines))
}

fn in_nft_table(table: &str, machines: Block) -> Option<Dropping> {
    let (name, body) = table.split_once('{')?;
    let name = name.trim();
    let mut words = name.split_whitespace();
    let (family, table_name) = (words.next()?, words.next()?);
    if !matches!(family, "ip" | "inet") || table_name.starts_with("virtax") {
        return None;
    }
    let chains: Vec<(&str, Vec<&str>)> = body
        .split("chain ")
        .skip(1)
        .filter_map(|chain| {
            let (chain_name, rest) = chain.split_once('{')?;
            let rules = rest.split('}').next()?;
            let lines = rules
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty() && !line.starts_with('#'))
                .collect();
            Some((chain_name.trim(), lines))
        })
        .collect();
    let rules_of = |name: &str| -> Vec<Rule> {
        chains
            .iter()
            .find(|(chain, _)| *chain == name)
            .map(|(_, lines)| {
                lines
                    .iter()
                    .filter(|line| !line.starts_with("type "))
                    .map(|line| nft_rule(line, machines))
                    .collect()
            })
            .unwrap_or_default()
    };
    let docker = rules_of(DOCKER_USER);
    chains.iter().find_map(|(chain, lines)| {
        let header = lines.first()?;
        let base = header.starts_with("type ")
            && header.contains("hook forward")
            && header.contains("policy drop");
        if !base {
            return None;
        }
        let mut walked = Walked::default();
        walk(&rules_of(chain), &docker, &mut walked);
        (!walked.through()).then(|| Dropping {
            chain: format!("table {name}, chain {chain}"),
            into: into(chains.iter().any(|(chain, _)| *chain == DOCKER_USER)),
        })
    })
}

fn nft_rule(line: &str, machines: Block) -> Rule {
    let mut words: Vec<&str> = Vec::new();
    let mut said = line.split_whitespace().peekable();
    while let Some(word) = said.next() {
        if word == "counter" {
            if said.peek() == Some(&"packets") {
                said.next();
                said.next();
                if said.peek() == Some(&"bytes") {
                    said.next();
                    said.next();
                }
            }
            continue;
        }
        words.push(word);
    }
    let holds = |block: &str| Block::parse(block).is_some_and(|block| block.holds(machines));
    let every = |block: &str| Block::parse(block).is_some_and(Block::every);
    let state = |state: &str| matches!(state, "related,established" | "established,related");
    match words.as_slice() {
        ["accept"] => Rule::Every,
        ["ip", "saddr" | "daddr", block, "accept"] if every(block) => Rule::Every,
        ["ip", "saddr", block, "accept"] if holds(block) => Rule::Out,
        ["ip", "daddr", block, "accept"] if holds(block) => Rule::Back,
        ["ip", "daddr", block, "ct", "state", ctstate, "accept"]
            if holds(block) && state(ctstate) =>
        {
            Rule::Back
        }
        ["ct", "state", ctstate, "accept"] if state(ctstate) => Rule::Back,
        ["return"] => Rule::Return,
        ["jump", chain] => Rule::Jump((*chain).to_owned()),
        [.., "accept"] => Rule::SomeAccepted,
        _ => Rule::Other,
    }
}
