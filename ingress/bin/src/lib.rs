pub mod addresses;
pub mod cluster;
pub mod configuration;
pub mod dns;
pub mod gateway;
mod metered;
mod pair;
pub mod proxy;
pub mod public;
pub mod report;
pub mod single_node;
pub mod state;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use tonic::transport::Server;
use tower::Layer;
use virtax_cluster::proof::NodeProof;
use virtax_cluster::{Cluster, Ingress, Learner, Node, ports};
use virtax_program::telemetry::grpc::{GrpcServerLayer, GrpcTrust, metrics_only};

use crate::configuration::Configuration;
use crate::state::Source;

/// Where the ingress node keeps the table that keeps its host from answering
/// a caller's packet for a public port before its programs carry it, which
/// the host loads as it boots (virtax-unanswered.service).
pub const UNANSWERED: &str = "/var/lib/virtax/ingress/unanswered.nft";

pub struct Flags {
    pub config: PathBuf,
    pub state: Option<PathBuf>,
    pub fake_init: Option<PathBuf>,
    pub edge: Vec<String>,
    /// Where the packet programs pin their maps and links.
    pub pins: PathBuf,
    /// A single node's pins, whose set of ports this node keeps.
    pub single_node_pins: Option<PathBuf>,
    /// For tests that run the node without root: given no edge, it joins no
    /// network, and so reaches no machine.
    pub without_network: bool,
}

pub async fn run(flags: Flags) -> anyhow::Result<()> {
    let Configuration {
        cluster: virtax_cluster::Configuration { common, own },
        ingress,
        ranges,
    } = Configuration::load(&flags.config)?;
    let this = own.at.to_string();
    let node = Node::Learner(Learner::Ingress(Ingress {
        name: own.name.clone(),
        at: own.at,
    }));
    let controls = common.controls.clone();
    let proof = NodeProof::new(Some(&common.node_key))?;
    let vouch = virtax_cluster::proof::Vouch::new(&common.node_key);
    let kek = common.kek.clone();
    let addresses = common.addresses.clone();
    let answered_from: Vec<String> = common
        .answered_from_worker()
        .map(|block| block.as_str().to_owned())
        .collect();
    let largest_segments: Vec<(String, u16)> = common
        .largest_segments()
        .map(|(block, bytes)| (block.as_str().to_owned(), bytes))
        .collect();

    let stop = virtax_program::stop_on_signals()?;
    let for_tests = flags.state.is_some() || flags.without_network;
    let (cluster, learned) = match flags.state {
        Some(path) => (
            Cluster::new(node, common)?,
            state::learn(Source::File(path), stop.clone())?,
        ),
        None => {
            let cluster = Cluster::start(node, common, &own.keep.join("ingress")).await?;
            // The machines' calls a public port's or a host's from is judged
            // by: on several nodes under their workers' addresses. Never
            // without a block: the fence fails closed.
            let machines = Some(cluster::Machines {
                block: machines_block(addresses.as_str())?,
                single_node: flags.single_node_pins.is_some(),
            });
            let learned = cluster::learn(
                Arc::clone(cluster.repository()),
                kek,
                ranges,
                machines,
                stop.clone(),
            );
            (cluster, learned)
        }
    };
    let cards = flags
        .edge
        .iter()
        .map(|card| card.parse())
        .collect::<Result<Vec<_>, _>>()?;
    // A single node's ingress node is in a namespace of its own: the host's
    // public ports are the worker's to keep unanswered, on its card.
    if flags.single_node_pins.is_none() {
        let mut public = Vec::with_capacity(ingress.addresses.len());
        for block in &ingress.addresses {
            public.extend(virtax_network::Block::v4(&block.to_string())?);
        }
        virtax_network::keep_unanswered_at_the_edge(
            &cards,
            &public,
            std::path::Path::new(UNANSWERED),
        );
    }
    let _carried = match joins_the_network(for_tests, &cards) {
        true => Some(public::serve(
            public::settings(
                &this,
                addresses.as_str(),
                cards,
                flags.pins.clone(),
                &answered_from,
                &largest_segments,
                flags.single_node_pins.is_some(),
            )?,
            own.name.clone(),
            ingress.dns.as_ref().map(|dns| dns.address),
            flags.single_node_pins.clone(),
            learned.clone(),
            stop.clone(),
        )?),
        false => None,
    };
    let inside = match flags.fake_init {
        Some(root) => {
            let fake = gateway::Backend::fake(root);
            if let gateway::Backend::Fake(fake) = &fake {
                fake.following(learned.clone());
            }
            fake
        }
        None => gateway::Backend::Reach(learned.clone(), proof.clone()),
    };
    tokio::spawn(gateway::serve(
        own.name.clone(),
        learned.clone(),
        inside,
        stop.clone(),
    ));
    if let Some(listener) = ingress.dns.clone() {
        tokio::spawn(dns::serve(listener, learned.clone(), stop.clone()));
    }
    tokio::spawn(proxy::serve(
        own.name.clone(),
        learned.clone(),
        proxy::Controls::new(cluster.controls().to_vec(), cluster.leading())
            .vouching(vouch)
            .from(proxy::Source::following(this.clone()).await),
        proxy::Wakes::new(Arc::new(proxy::Asking::new(
            own.name.clone(),
            &controls,
            proof.clone(),
            cluster.leading(),
        ))),
        stop.clone(),
    ));
    let repository = Arc::clone(cluster.repository());
    tokio::spawn(report::report(
        own.name.clone(),
        ingress,
        controls,
        proof,
        move || repository.said_held(),
        report::Rounds {
            every: report::EVERY,
            learned,
        },
        stop.clone(),
    ));

    let replica_layer = GrpcServerLayer::new(
        GrpcTrust::Excluded,
        virtax_cluster::proto::METHODS,
        metrics_only,
    );
    let served = virtax_program::serve_tcp(
        Server::builder().add_service(replica_layer.layer(cluster.replica())),
        SocketAddr::new(own.listen, ports::REPLICA),
        stop,
    )
    .await;
    cluster.stop().await;
    served?;
    Ok(())
}

/// Whether the node joins the cluster's network at its start: always, edge
/// card or not, as it reaches the machines it serves over that network alone;
/// an edge card is only where public ports arrive. A host that cannot carry
/// the network stops the node at its start, saying what it lacks. Only a node
/// started for tests (its state read from a file, or `--without-network`),
/// given no edge, does not, so that it runs without root.
pub fn joins_the_network(for_tests: bool, cards: &[virtax_network::CardName]) -> bool {
    !for_tests || !cards.is_empty()
}

#[cfg(test)]
mod joins_tests {
    use super::joins_the_network;

    /// A node joins its network with an edge card or without one; only one
    /// started for tests, given none, does not.
    #[test]
    fn a_node_joins_the_network_whether_or_not_it_is_given_an_edge() {
        let card: virtax_network::CardName = "enp1s0".parse().expect("a card");
        assert!(joins_the_network(false, &[]));
        assert!(joins_the_network(false, std::slice::from_ref(&card)));
        assert!(joins_the_network(true, std::slice::from_ref(&card)));
        assert!(!joins_the_network(true, &[]));
    }
}

/// The cluster's machines' block as this node's programs read it
/// (`public::settings`): its network, whatever address of it was written.
/// One that cannot be read at all stops the node, as those settings do.
pub fn machines_block(written: &str) -> anyhow::Result<addresses::AddressBlock> {
    let block: virtax_network::Block = written.parse().map_err(|error| {
        anyhow::anyhow!("the machines' block {written:?} cannot be read: {error}")
    })?;
    let network = std::net::Ipv4Addr::from_bits(block.address().to_bits() & block.mask().to_bits());
    format!("{network}/{}", block.prefix())
        .parse()
        .map_err(|error| anyhow::anyhow!("the machines' block {written:?} cannot be read: {error}"))
}

#[cfg(test)]
mod machines_block_tests {
    /// The fence's block is read as the programs read it, its network,
    /// whatever address of it was written, and one that cannot be read is
    /// refused: the fence is never off for a block written amiss.
    #[test]
    fn the_machines_block_is_read_as_its_network_or_refused() {
        assert_eq!(
            super::machines_block("10.64.0.0/10").unwrap().to_string(),
            "10.64.0.0/10"
        );
        assert_eq!(
            super::machines_block("10.64.0.5/10").unwrap().to_string(),
            "10.64.0.0/10"
        );
        assert!(
            "10.64.0.5/10"
                .parse::<crate::addresses::AddressBlock>()
                .is_err(),
            "the ingress's own reading refuses it: taken with it, the fence was off"
        );
        for unreadable in ["10.64.0.0", "10.64.0.0/33", "not a block", ""] {
            assert!(super::machines_block(unreadable).is_err(), "{unreadable}");
        }
    }
}
