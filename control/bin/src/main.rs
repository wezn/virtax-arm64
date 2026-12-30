use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use tower::Layer;
use virtax_cluster::{Cluster, Configuration, Control, Node, ports};

use crate::api::Api;

mod access;
mod acme;
mod answered;
mod api;
mod borrowed;
mod build;
mod by_address;
mod certificate;
mod channels;
mod cluster;
mod disk;
mod drain;
mod events;
mod failure;
mod fs;
mod gate;
mod gateway;
mod given;
mod health;
mod host;
mod identity;
mod inside;
mod issue;
mod issuer;
mod judged;
mod license;
mod limits;
mod machine;
#[cfg(test)]
mod machines_held;
mod network;
mod no_room;
mod operator;
mod own;
mod pinned;
mod point;
mod port;
mod range;
mod reach;
mod registry;
mod reports;
mod secret;
mod services;
mod signing;
mod sizes;
mod things;
mod usage;
mod world;
mod zone;
use virtax_control_api::access::access_server::AccessServer;
use virtax_control_api::certificate::certificate_server::CertificateServer;
use virtax_control_api::cluster::cluster_server::ClusterServer;
use virtax_control_api::disk::disk_server::DiskServer;
use virtax_control_api::fs::fs_server::FsServer;
use virtax_control_api::gateway::gateway_server::GatewayServer;
use virtax_control_api::guest_service::guest_service_server::GuestServiceServer;
use virtax_control_api::host::host_server::HostServer;
use virtax_control_api::host_service::host_service_server::HostServiceServer;
use virtax_control_api::inside::inside_server::InsideServer;
use virtax_control_api::issuer::issuer_server::IssuerServer;
use virtax_control_api::license::license_server::LicenseServer;
use virtax_control_api::machine::machine_server::MachineServer;
use virtax_control_api::network::network_server::NetworkServer;
use virtax_control_api::point::point_server::PointServer;
use virtax_control_api::port::port_server::PortServer;
use virtax_control_api::range::range_server::RangeServer;
use virtax_control_api::registry::registry_credential_server::RegistryCredentialServer;
use virtax_control_api::secret::secret_server::SecretServer;
use virtax_control_api::usage_reports::usage_reports_server::UsageReportsServer;
use virtax_control_api::zone::zone_server::ZoneServer;

#[derive(Parser)]
struct Flags {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Make an API key of the operator through the running cluster, and print its secret once
    Key {
        #[arg(long)]
        name: Option<String>,
    },
    /// List the operator's API keys
    Keys,
    /// Revoke one of the operator's API keys
    Revoke { key: String },
    /// Take a snapshot of this node's state and purge its log up to it, so a node that joins gets the state as data
    Compact,
    /// Mark a frozen disk layer that nothing was ever written to as empty and whole
    Empty { layer: String },
    /// Show a disk's layers as this control node's state has them: each frozen or live, whole or not, its segments, and which worker has the disk open or still holds it; with no disk, every disk's
    Layers {
        /// The disk; every disk when left out
        disk: Option<String>,
        /// Only the frozen layers that are not whole and have nothing in the pool, one line each with its disk: those an operator may record empty once no worker holds their disk
        #[arg(long)]
        not_whole: bool,
    },
    /// Read the node's configuration as a start does, and say "ok" or why it cannot be used, with none of its values
    CheckConfig {
        /// Other control nodes' configurations, each read as a start reads it: their reserved lists must be this one's
        others: Vec<std::path::PathBuf>,
    },
    /// Print the rules this build applies, as JSON: {"from": OLDEST, "to": NEWEST}; needs no configuration
    Applies,
}

/// Why `check-config` refuses: a configuration that cannot be used, or two
/// control nodes whose reserved lists differ.
#[derive(Debug, thiserror::Error)]
enum Unchecked {
    #[error(transparent)]
    Unusable(#[from] virtax_cluster::configuration::Unreadable),
    #[error(
        "control node {one} and control node {other} are given different reserved lists: every control node is given the same one"
    )]
    ReservedDiffers { one: String, other: String },
}

/// Reads the configuration at `config` and each of `others` as a start
/// does, and compares their reserved lists with this one's.
fn checked(config: &std::path::Path, others: &[std::path::PathBuf]) -> Result<(), Unchecked> {
    let own = Configuration::load(config)?;
    for other in others {
        let other = Configuration::load(other)?;
        if !own.common.reserved.same_as(&other.common.reserved) {
            return Err(Unchecked::ReservedDiffers {
                one: own.own.name.to_string(),
                other: other.own.name.to_string(),
            });
        }
    }
    Ok(())
}

/// Prints the rules this build applies, as JSON, for the release to say
/// them in its manifest.
fn applies() -> ExitCode {
    let applies = virtax_cluster::APPLIES;
    println!(r#"{{"from":{},"to":{}}}"#, applies.from, applies.to);
    ExitCode::SUCCESS
}

/// How long a stopping control node gives calls still open: its streams end
/// at once, and a unary call takes far less than this.
const STOPPING: std::time::Duration = std::time::Duration::from_secs(1);

#[tokio::main]
async fn main() -> ExitCode {
    let flags = Flags::parse();
    if let Some(Command::Applies) = flags.command {
        return applies();
    }
    let Some(config) = flags.config.clone() else {
        eprintln!("--config names the node's configuration");
        return ExitCode::from(2);
    };
    let ran = match flags.command {
        Some(command) => {
            virtax_program::logs();
            match command {
                Command::Key { name } => operator::key(&config, name).await,
                Command::Keys => operator::keys(&config).await,
                Command::Revoke { key } => operator::revoke(&config, key).await,
                Command::Compact => operator::compact(&config).await,
                Command::Empty { layer } => operator::empty(&config, layer).await,
                Command::Layers { disk, not_whole } => {
                    operator::layers(&config, disk, not_whole).await
                }
                Command::CheckConfig { others } => {
                    return virtax_program::checked::config_checked(checked(&config, &others));
                }
                Command::Applies => return applies(),
            }
        }
        None => match Configuration::load(&config) {
            Ok(loaded) => {
                let telemetry = match virtax_program::telemetry::init(
                    virtax_program::telemetry::Service::Control,
                    Some(loaded.own.name.as_str()),
                    loaded.common.telemetry.as_ref(),
                ) {
                    Ok(telemetry) => telemetry,
                    Err(error) => {
                        eprintln!("error: {:#}", anyhow::Error::from(error));
                        return ExitCode::FAILURE;
                    }
                };
                let ran = run(loaded).await;
                return telemetry.ended(ran);
            }
            Err(error) => {
                eprintln!("error: {:#}", anyhow::Error::from(error));
                return ExitCode::FAILURE;
            }
        },
    };
    match ran {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(Configuration { common, own }: Configuration) -> anyhow::Result<()> {
    let report_to = reports::receiver(own.report_to.as_ref())?;
    let report_every = own.report_every.map_or(reports::EVERY, |every| {
        std::time::Duration::from_secs(every.0.max(1))
    });
    let node = Node::Control(Control {
        name: own.name,
        at: own.at,
    });
    if let Some(provider) = &common.sign_in
        && !signing::issuer_reached_safely(provider)
    {
        tracing::error!(
            issuer = provider.issuer,
            "{}; API keys work as before",
            signing::ISSUER_NOT_HTTPS
        );
    }
    let vouch = virtax_cluster::proof::Vouch::new(&common.node_key);
    let cluster = Cluster::start(node, common, &own.keep.join("control")).await?;
    let replica = cluster.replica();
    let nodes = cluster.nodes();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let api = Api::new(Arc::new(cluster));

    let gate = gate::Gate::new(api.clone());
    let api_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
        virtax_program::telemetry::grpc::GrpcTrust::AuthenticatedOnly,
        virtax_control_api::METHODS,
        virtax_program::telemetry::grpc::control_trace_mode,
    );
    let nodes_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
        virtax_program::telemetry::grpc::GrpcTrust::Internal,
        virtax_cluster::proto::METHODS,
        virtax_program::telemetry::grpc::nodes_trace_mode,
    );
    let replica_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
        virtax_program::telemetry::grpc::GrpcTrust::Excluded,
        virtax_cluster::proto::METHODS,
        virtax_program::telemetry::grpc::metrics_only,
    );
    let stop = virtax_program::stop_on_signals()?;
    {
        let (told, streams) = (stop.clone(), api.stop.clone());
        tokio::spawn(async move {
            told.cancelled().await;
            streams.cancel();
        });
    }
    tokio::spawn({
        let api = api.clone();
        crate::by_address::follow_names(
            api.cluster.common().controls.clone(),
            move || api.state(),
            stop.clone(),
        )
    });
    tokio::spawn(health::check(api.clone(), stop.clone()));
    tokio::spawn(issue::obtain(api.clone(), stop.clone()));
    tokio::spawn(drain::drain(api.clone(), stop.clone()));
    tokio::spawn(
        Arc::clone(&api.events).record(Arc::clone(api.cluster.repository()), stop.clone()),
    );
    tokio::spawn(Arc::clone(&api.events).leaders(Arc::clone(&api.cluster), stop.clone()));
    tokio::spawn(world::watch(api.clone(), stop.clone()));
    tokio::spawn(own::keep(api.clone(), stop.clone()));
    tokio::spawn(build::tell(api.clone(), stop.clone()));
    tokio::spawn(sizes::say(api.clone(), stop.clone()));
    tokio::spawn(identity::give(api.clone(), stop.clone()));
    reports::answer_others(&api);
    tokio::spawn(reports::send(
        api.clone(),
        report_to,
        report_every,
        stop.clone(),
    ));
    build::answer_raise_due(&api.cluster, &api.raise);
    tokio::spawn(build::raise(api.clone(), stop.clone()));
    tokio::spawn(judged::judge_again(api.clone(), stop.clone()));
    let held: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    if let Some(mut watching) = api.cluster.repository().watch_held() {
        let (held, stop) = (Arc::clone(&held), stop.clone());
        tokio::spawn(async move {
            if let Ok(why) = watching.wait_for(Option::is_some).await {
                let why = why.clone().unwrap_or_default();
                tracing::error!("this control node takes no part in the cluster any more: {why}");
                if let Ok(mut held) = held.lock() {
                    *held = Some(why);
                }
                stop.cancel();
            }
        });
    }
    let cluster = Arc::clone(&api.cluster);
    // The services whose callers send streams: a stream a caller cancelled
    // is not ended (rules/grpc `cut`), which tonic alone would read it as.
    use virtax_program::passed::CutIsFailure;
    let api_server = || {
        virtax_program::server()
            .add_service(gate.layer(api_layer.layer(ClusterServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(NetworkServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(DiskServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(CutIsFailure(MachineServer::new(api.clone())))))
            .add_service(gate.layer(api_layer.layer(PointServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(RangeServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(PortServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(GatewayServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(HostServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(ZoneServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(IssuerServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(CertificateServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(SecretServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(RegistryCredentialServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(AccessServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(HostServiceServer::new(api.clone()))))
            .add_service(
                gate.layer(api_layer.layer(CutIsFailure(GuestServiceServer::new(api.clone())))),
            )
            .add_service(gate.layer(api_layer.layer(CutIsFailure(InsideServer::new(api.clone())))))
            .add_service(gate.layer(api_layer.layer(LicenseServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(UsageReportsServer::new(api.clone()))))
            .add_service(gate.layer(api_layer.layer(CutIsFailure(FsServer::new(api.clone())))))
    };
    let api_at = SocketAddr::new(own.listen, virtax_control_api::PORT);
    let api_also = own.api_listen.filter(|at| *at != api_at);
    // A connection an ingress node carries names its caller in a header,
    // believed only from a control or an ingress node, with what a node of
    // the cluster says of that very connection.
    let believe: virtax_program::carried::Believe = {
        let api = api.clone();
        Arc::new(
            move |named: &virtax_program::carried::Named, said: Option<&[u8]>| {
                let state = api.state();
                let common = api.cluster.common();
                let nodes = crate::by_address::Nodes {
                    controls: &common.controls,
                    state: &state,
                };
                crate::by_address::judge_carried(&nodes, &vouch, named, said)
            },
        )
    };
    let served = tokio::try_join!(
        virtax_program::carried::serve_carried_within(
            api_server(),
            api_at,
            believe.clone(),
            stop.clone(),
            STOPPING
        ),
        {
            let (also, stop) = (api_also.map(|at| (api_server(), at)), stop.clone());
            async move {
                match also {
                    Some((server, at)) => {
                        virtax_program::carried::serve_carried_within(
                            server, at, believe, stop, STOPPING,
                        )
                        .await
                    }
                    None => Ok(()),
                }
            }
        },
        virtax_program::serve_tcp_within(
            virtax_program::server().add_service(nodes_layer.layer(nodes)),
            SocketAddr::new(own.listen, ports::NODES),
            stop.clone(),
            STOPPING,
        ),
        virtax_program::serve_tcp_within(
            virtax_program::server().add_service(replica_layer.layer(replica)),
            SocketAddr::new(own.listen, ports::REPLICA),
            stop,
            STOPPING,
        ),
    );
    cluster.stop().await;
    served?;
    if let Some(why) = held.lock().ok().and_then(|held| held.clone()) {
        anyhow::bail!("this control node takes no part in the cluster: {why}");
    }
    Ok(())
}
