use std::time::Duration;

use tokio_util::sync::CancellationToken;
use virtax_cluster::proof::NodeProof;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{Dns, HereRequest, IngressConfig as Config};
use virtax_cluster::{Control, NodeName, ports};

use crate::configuration::IngressConfig;
use crate::state::Learned;

pub const EVERY: Duration = Duration::from_secs(10);
/// How long one control node may take to answer a report: one that does not
/// answer at all holds up no other, and no later round.
pub const PATIENCE: Duration = Duration::from_secs(2);

pub fn here(from: &NodeName, config: &IngressConfig) -> HereRequest {
    HereRequest {
        has: Some(virtax_cluster::host_has()),
        from: from.to_string(),
        config: Some(Config {
            addresses: config.addresses.iter().map(ToString::to_string).collect(),
            dns: config.dns.as_ref().map(|dns| Dns {
                address: dns.address.to_string(),
                name: dns.name.to_string(),
            }),
        }),
        build: virtax_cluster::BUILD.to_owned(),
        held: None,
        applies: Some(virtax_cluster::APPLIES),
        size: virtax_cluster::host_size(),
    }
}

/// When a node reports: each `every`, and at once when `learned`, its view
/// of the cluster, first names it among the ingress nodes.
pub struct Rounds {
    pub every: Duration,
    pub learned: Learned,
}

/// Tells every control node, each round, that this ingress node is here:
/// all of them at once, so that whichever leads hears it. It tells them at
/// once, too, when it sees it has joined: what it holds is taken only from a
/// member, so the report that takes it is not left to the next round.
pub async fn report(
    from: NodeName,
    config: IngressConfig,
    controls: Vec<Control>,
    proof: NodeProof,
    held: impl Fn() -> Option<String>,
    rounds: Rounds,
    stop: CancellationToken,
) {
    let Rounds { every, learned } = rounds;
    let mut request = here(&from, &config);
    let clients: Vec<_> = controls
        .into_iter()
        .filter_map(|control| {
            match virtax_program::node_channel(control.at.as_str(), ports::NODES) {
                Ok(channel) => Some((
                    control,
                    NodesClient::with_interceptor(channel, proof.carry()),
                )),
                Err(error) => {
                    tracing::warn!(control = %control.name, %error, "cannot reach a control node");
                    None
                }
            }
        })
        .collect();
    let mut ticks = tokio::time::interval(every);
    let mut joining = Joining::new(&from, learned);
    let mut sending = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = joining.next(&mut ticks) => {}
        }
        while sending.try_join_next().is_some() {}
        request.held = held();
        for (control, client) in &clients {
            let (name, mut client, request) =
                (control.name.clone(), client.clone(), request.clone());
            sending.spawn(async move {
                match tokio::time::timeout(PATIENCE, client.here(request)).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(status)) => {
                        tracing::debug!(control = %name, %status, "the control node did not take the report");
                    }
                    Err(_) => {
                        tracing::debug!(control = %name, "the control node did not answer the report in time");
                    }
                }
            });
        }
    }
}

/// Whether this node is among the cluster's ingress nodes, as its view says,
/// followed so that the report after its join goes at once.
struct Joining<'a> {
    from: &'a NodeName,
    learned: Option<Learned>,
    member: bool,
}

impl<'a> Joining<'a> {
    fn new(from: &'a NodeName, learned: Learned) -> Self {
        let member = Self::named(from, &learned);
        Self {
            from,
            learned: Some(learned),
            member,
        }
    }

    fn named(from: &NodeName, learned: &Learned) -> bool {
        learned
            .borrow()
            .ingresses
            .iter()
            .any(|ingress| &ingress.name == from)
    }

    /// Until the next report is due: the next of `ticks`, or the moment the
    /// view first names this node, after which `ticks` count from then.
    async fn next(&mut self, ticks: &mut tokio::time::Interval) {
        loop {
            let Some(learned) = self.learned.as_mut() else {
                ticks.tick().await;
                return;
            };
            tokio::select! {
                _ = ticks.tick() => return,
                changed = learned.changed() => {
                    if changed.is_err() {
                        self.learned = None;
                        continue;
                    }
                    learned.borrow_and_update();
                    let now = Self::named(self.from, learned);
                    let joined = now && !self.member;
                    self.member = now;
                    if joined {
                        ticks.reset();
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "report_tests.rs"]
mod tests;
