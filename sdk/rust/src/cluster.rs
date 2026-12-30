//! The cluster as a whole: which build it runs, and which rules it applies changes by.

use virtax_client::api::cluster as api;

use crate::Error;
use crate::client::Client;
use crate::ids::NodeName;
use crate::units::Bytes;

/// The rules a build can apply changes by: every one from `from`, the oldest it still knows, to `to`, the newest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Applies {
    /// The oldest rules it still knows.
    pub from: u32,
    /// The newest rules it knows.
    pub to: u32,
}

impl Applies {
    /// Every rule from `from` to `to`.
    #[must_use]
    pub const fn new(from: u32, to: u32) -> Self {
        Self { from, to }
    }

    pub(crate) fn wire(self) -> virtax_cluster_proto::Applies {
        virtax_cluster_proto::Applies {
            from: self.from,
            to: self.to,
        }
    }
}

/// A node that holds a raise of the rules back.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Waiting {
    /// The node, by name.
    pub node: String,
    /// What its build applies; none when the node has not said, as one that is down has not.
    pub applies: Option<Applies>,
    /// From a raise into the cluster's fourteenth rules: the addresses the node holds while it is no member, which
    /// hold the raise back until it joins; empty for a node held back by its build.
    pub holds: Vec<String>,
}

/// A raise of the rules that some node's build is ready for and others hold back.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Raise {
    /// The newest rules that the build of some node applies.
    pub to: u32,
    /// The nodes that cannot apply those rules, or have not said that they can; none when every node can.
    pub waits_for: Vec<Waiting>,
    /// When the leader raises the rules: there once no node holds the raise back.
    pub due: Option<std::time::SystemTime>,
}

/// Which build the cluster runs, and which rules it applies changes by.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Version {
    /// The build of the control node that answered.
    pub build: String,
    /// The nodes that run another build, by name; none when all run the same.
    pub differing: Vec<String>,
    /// The rules the cluster applies changes by now.
    pub rules: u32,
    /// There while some node's build applies newer rules than the agreed ones: with the nodes that hold the raise
    /// back, or, when none does, with when it is due.
    pub raise: Option<Raise>,
}

pub(crate) fn applies(wire: virtax_cluster_proto::Applies) -> Applies {
    Applies {
        from: wire.from,
        to: wire.to,
    }
}

impl Version {
    pub(crate) fn from_wire(answer: api::VersionAnswer) -> Self {
        Self {
            build: answer.build,
            differing: answer.differing,
            rules: answer.rules.max(1),
            raise: answer.raise.map(|raise| Raise {
                to: raise.to,
                waits_for: raise
                    .waits_for
                    .into_iter()
                    .map(|one| Waiting {
                        node: one.node,
                        applies: one.applies.map(applies),
                        holds: one.holds,
                    })
                    .collect(),
                due: crate::wire::time(raise.due.as_ref()),
            }),
        }
    }
}

/// One volume of the pool, such as an NVMe over TCP volume, as the cluster's state has it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PoolVolumeSeen {
    /// The volume's name, as the configuration names it.
    pub volume: String,
    /// How large it is, as the workers see it.
    pub size: Bytes,
    /// How much of it layers hold: the disks' and the memory that is kept in it.
    pub used: Bytes,
    /// How much of it is handed to workers to write in, used or not.
    pub handed: Bytes,
    /// The same, for each worker that has been handed some of it.
    pub by: Vec<SeenBy>,
}

/// How much of a pool volume one worker has been handed, and how much of that layers hold.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SeenBy {
    /// The worker.
    pub node: NodeName,
    /// How much it has been handed.
    pub handed: Bytes,
    /// How much of that layers hold.
    pub used: Bytes,
}

/// The pool: every volume of it, and how much of it is kept for what is new: [`Client::pool`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Pool {
    /// Every volume, in the order of their names.
    pub volumes: Vec<PoolVolumeSeen>,
    /// How much of the pool is kept for what is new.
    pub reserve: Bytes,
}

/// What the cluster as a whole has and uses, added up from its nodes and its pool: [`Client::totals`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Totals {
    /// The workers that are members.
    pub workers: u32,
    /// The machines there are, in any phase.
    pub machines: u32,
    /// The processors of all workers, as far as they have said.
    pub cpus: u64,
    /// The memory of all workers.
    pub memory: Bytes,
    /// The memory in use on all workers, as they last said.
    pub memory_used: Bytes,
    /// The size of every volume of the pool.
    pub pool: Bytes,
    /// How much of the pool layers hold.
    pub pool_used: Bytes,
    /// The same for the workers of each architecture the cluster has, x86-64 first: what a machine of that
    /// architecture can be placed on.
    pub by_architecture: Vec<ArchitectureTotals>,
}

/// What the workers of one architecture have and use: [`Totals::by_architecture`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ArchitectureTotals {
    /// The architecture.
    pub architecture: crate::Architecture,
    /// Its workers that are members.
    pub workers: u32,
    /// The machines of that architecture, in any phase.
    pub machines: u32,
    /// The processors of its workers.
    pub cpus: u64,
    /// The memory of its workers.
    pub memory: Bytes,
    /// The memory in use on its workers, as they last said.
    pub memory_used: Bytes,
}

impl Client {
    /// How much of the pool is kept for what is new, and every volume of it with how much is used and handed out,
    /// and to which worker.
    ///
    /// # Errors
    ///
    /// When the control API cannot answer.
    pub async fn pool(&self) -> Result<Pool, Error> {
        let answer = self
            .services
            .cluster
            .clone()
            .pool(api::PoolRequest {})
            .await?
            .into_inner();
        Ok(Pool {
            volumes: answer
                .volumes
                .into_iter()
                .map(|volume| PoolVolumeSeen {
                    volume: volume.volume,
                    size: Bytes::new(volume.size),
                    used: Bytes::new(volume.used),
                    handed: Bytes::new(volume.handed),
                    by: volume
                        .by
                        .into_iter()
                        .map(|by| SeenBy {
                            node: by.node.into(),
                            handed: Bytes::new(by.handed),
                            used: Bytes::new(by.used),
                        })
                        .collect(),
                })
                .collect(),
            reserve: Bytes::new(answer.reserve),
        })
    }

    /// What the cluster as a whole has and uses.
    ///
    /// # Errors
    ///
    /// When the control API cannot answer.
    pub async fn totals(&self) -> Result<Totals, Error> {
        let totals = self
            .services
            .cluster
            .clone()
            .totals(api::TotalsRequest {})
            .await?
            .into_inner();
        Ok(Totals {
            workers: totals.workers,
            machines: totals.machines,
            cpus: totals.cpus,
            memory: Bytes::new(totals.memory),
            memory_used: Bytes::new(totals.memory_used),
            pool: Bytes::new(totals.pool),
            pool_used: Bytes::new(totals.pool_used),
            by_architecture: totals
                .by_architecture
                .iter()
                .filter_map(|one| {
                    Some(ArchitectureTotals {
                        architecture: crate::Architecture::of_wire(one.architecture)?,
                        workers: one.workers,
                        machines: one.machines,
                        cpus: one.cpus,
                        memory: Bytes::new(one.memory),
                        memory_used: Bytes::new(one.memory_used),
                    })
                })
                .collect(),
        })
    }

    /// Which build the cluster runs, and which rules it applies changes by, with what holds a raise back.
    pub async fn version(&self) -> Result<Version, Error> {
        let answer = self
            .services
            .cluster
            .clone()
            .version(api::VersionRequest {})
            .await?;
        Ok(Version::from_wire(answer.into_inner()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_from_before_the_rules_is_at_the_first_and_a_raise_names_who_holds_it_back() {
        let old = Version::from_wire(api::VersionAnswer {
            build: String::from("b"),
            ..Default::default()
        });
        assert_eq!((old.rules, old.raise), (1, None));
        let raising = Version::from_wire(api::VersionAnswer {
            build: String::from("b"),
            differing: vec![String::from("w1")],
            rules: 1,
            raise: Some(api::Raise {
                to: 2,
                waits_for: vec![
                    api::RaiseWaitsFor {
                        node: String::from("w1"),
                        applies: Some(virtax_cluster_proto::Applies { from: 1, to: 1 }),
                        holds: Vec::new(),
                    },
                    api::RaiseWaitsFor {
                        node: String::from("w2"),
                        applies: None,
                        holds: Vec::new(),
                    },
                ],
                due: None,
            }),
        });
        assert_eq!(
            raising.raise,
            Some(Raise {
                to: 2,
                waits_for: vec![
                    Waiting {
                        node: String::from("w1"),
                        applies: Some(Applies { from: 1, to: 1 }),
                        holds: Vec::new(),
                    },
                    Waiting {
                        node: String::from("w2"),
                        applies: None,
                        holds: Vec::new(),
                    },
                ],
                due: None,
            })
        );
    }
}
