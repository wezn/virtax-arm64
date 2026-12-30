use std::future::Future;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};
use virtax_cluster::apply::Named;
use virtax_cluster::proto::{
    Health, Holding, Ingress, Learner, Member, Membership, Placed, Placement, Worker, learner,
};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::cluster::{
    DrainRequest, JoinRequest, LeaveRequest, NodesAnswer, NodesRequest, PoolAnswer, PoolRequest,
    UndrainRequest, VersionRequest,
};
use virtax_control_api::license::license_client::LicenseClient;
use virtax_control_api::license::{InstallRequest, LicenseSeen, license_seen};
use virtax_control_api::machine::ListRequest;
use virtax_control_api::machine::machine_client::MachineClient;

use crate::failure::Failure;
use crate::spec::ControlNode;
use crate::ssh::Tunnel;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberKind {
    Worker,
    Ingress,
}

pub fn member_name_and_kind(member: &Member) -> Option<(&str, MemberKind)> {
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Worker(worker) => Some((worker.name.as_str(), MemberKind::Worker)),
        learner::Kind::Ingress(ingress) => Some((ingress.name.as_str(), MemberKind::Ingress)),
    }
}

/// Mirrors `virtax_cluster::apply::place::takes_machines` for workers.
pub fn is_worker_available_for_placement(member: &Member) -> bool {
    matches!(member_name_and_kind(member), Some((_, MemberKind::Worker)))
        && member.membership() == Membership::Serving
        && member.health() == Health::Alive
        && member
            .placement
            .is_none_or(|placement| placement == Placement::Included as i32)
}

/// Why a worker is drained: to update it in place, or to take it out of the
/// cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainFor {
    Update,
    Removal,
}

/// Verifies that draining `name` can make progress before initiating `Cluster/Drain`.
pub fn check_can_drain_worker(
    name: &str,
    why: DrainFor,
    members: &[Member],
    machines_on_worker: &[String],
) -> Result<()> {
    if machines_on_worker.is_empty() {
        return Ok(());
    }
    let listed = format_machine_list(machines_on_worker);
    if let Some(target) = members
        .iter()
        .find(|member| member_name_and_kind(member) == Some((name, MemberKind::Worker)))
        && target.health() == Health::Dead
    {
        bail!(
            "cannot drain dead worker '{name}': {} machine(s) ({listed}) are still placed on it; bring the worker back online or stop/remove those machines first",
            machines_on_worker.len()
        );
    }

    let other_available = members.iter().any(|member| {
        member_name_and_kind(member).is_some_and(|(other, kind)| {
            kind == MemberKind::Worker && other != name && is_worker_available_for_placement(member)
        })
    });
    if !other_available {
        let (done, instead) = match why {
            DrainFor::Update => (
                "updated",
                "Stop or hibernate those machines first (vx machine stop, vx machine hibernate), run virtax-install up again, and start or wake them once it is done; or add a worker to cluster.toml for them to move to",
            ),
            DrainFor::Removal => (
                "removed",
                "Stop or hibernate those machines first (vx machine stop, vx machine hibernate) and run virtax-install up again, or keep the worker in cluster.toml",
            ),
        };
        bail!(
            "worker '{name}' cannot be {done}: it has {} machine(s) on it ({listed}), and no other worker is serving, alive and taking machines, so its drain could never finish. {instead}.",
            machines_on_worker.len()
        );
    }
    Ok(())
}

/// The refusal of a run that would change the cluster's only worker while it runs machines: `name` has to be
/// drained (`changes`), holds `machines`, and no other member is a worker serving, alive and taking machines. A run
/// that changes nothing of the worker is never refused, whatever runs there.
pub fn nowhere_to_move(
    name: &str,
    changes: bool,
    members: &[Member],
    machines: &[String],
) -> Option<crate::failure::Failure> {
    let elsewhere = members.iter().any(|member| {
        member_name_and_kind(member).is_some_and(|(other, _)| other != name)
            && is_worker_available_for_placement(member)
    });
    match changes && !machines.is_empty() && !elsewhere {
        true => Some(crate::failure::Failure::NowhereToMove {
            worker: name.to_owned(),
            machines: machines.len(),
        }),
        false => None,
    }
}

fn format_machine_list(ids: &[String]) -> String {
    const LIMIT: usize = 5;
    if ids.len() <= LIMIT {
        ids.join(", ")
    } else {
        format!("{}, +{} more", ids[..LIMIT].join(", "), ids.len() - LIMIT)
    }
}

/// How long a join refused because the node has not yet said which rules
/// its build applies is asked again, and how often.
#[derive(Debug, Clone, Copy)]
pub struct Asking {
    pub every: Duration,
    pub at_most: Duration,
}

const APPLIES_SAID: Asking = Asking {
    every: Duration::from_millis(1500),
    at_most: Duration::from_secs(60),
};

/// Asks `ask` to join `name` until it is let in. A refusal because the
/// cluster cannot yet tell that the node's build applies its rules is asked
/// again, as `asking` says: a node that has just started says which rules it
/// applies a moment after its port opens. Any other refusal ends it at once.
pub async fn joined_once_rules_said<Ask, Asked>(
    name: &str,
    kind: MemberKind,
    asking: Asking,
    mut ask: Ask,
) -> Result<bool>
where
    Ask: FnMut() -> Asked,
    Asked: Future<Output = Result<Result<(), Status>>>,
{
    let (kind, unit) = match kind {
        MemberKind::Worker => ("worker", "virtax-worker.service"),
        MemberKind::Ingress => ("ingress", "virtax-ingress.service"),
    };
    let began = Instant::now();
    let mut said = false;
    loop {
        match ask().await? {
            Ok(()) => return Ok(true),
            Err(status) if status.code() == Code::AlreadyExists => return Ok(false),
            Err(status) if cannot_follow(&status) && began.elapsed() < asking.at_most => {
                if !said {
                    println!("  waiting for {kind} '{name}' to say which rules its build applies");
                    said = true;
                }
                tokio::time::sleep(asking.every).await;
            }
            Err(status) if cannot_follow(&status) => bail!(
                "Cluster/Join failed for '{name}': {status}. It was asked again for {}s and the {kind} never said which rules its build applies. Run virtax-install up again; if it is refused again, check that {unit} runs on {kind} '{name}' (journalctl -u {unit})",
                asking.at_most.as_secs()
            ),
            Err(status) => bail!("Cluster/Join failed for '{name}': {status}"),
        }
    }
}

/// Whether `status` is the cluster's refusal of a node whose build it cannot
/// tell applies the rules it has agreed to.
pub fn cannot_follow(status: &Status) -> bool {
    status.code() == Code::FailedPrecondition
        && detail_name(status).as_deref() == Some(virtax_cluster::proto::CannotFollow::NAME)
}

#[derive(Clone, PartialEq, prost::Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

fn detail_name(status: &Status) -> Option<String> {
    let decoded = <RpcStatus as prost::Message>::decode(status.details()).ok()?;
    decoded
        .details
        .into_iter()
        .next()?
        .type_url
        .strip_prefix("type.googleapis.com/")
        .map(str::to_owned)
}

pub struct ControlSession {
    leader_name: String,
    tunnel: Tunnel,
    api_key: String,
    /// The rules the release's build applies, as its manifest says them:
    /// what a node joins as applying, so that the cluster need not wait to
    /// hear it from the node.
    applies: Option<crate::failure::Applies>,
}

impl ControlSession {
    /// A session with the leader, as any control node of the cluster file
    /// names it (see [`leader_among`]), within [`LEADER_BOUND`].
    pub async fn connect_leader(controls: &[ControlNode], api_key: &str) -> Result<Self> {
        let names: Vec<String> = controls.iter().map(|node| node.name.clone()).collect();
        let (tunnel, leader_name) = leader_among(
            &names,
            |at| {
                let node = controls[at].clone();
                let api_key = api_key.to_owned();
                async move { asked_of(&node, &api_key).await }
            },
            |leader| {
                let node = controls.iter().find(|node| node.name == leader).cloned();
                async move {
                    let node = node.ok_or_else(|| String::from("it is not in cluster.toml"))?;
                    Tunnel::open(&node.ssh, &node.at, virtax_control_api::PORT)
                        .await
                        .map_err(|error| format!("{error:#}"))
                }
            },
            LEADER_BOUND,
            Duration::from_secs(1),
        )
        .await?;
        Ok(Self {
            leader_name,
            tunnel,
            api_key: api_key.to_owned(),
            applies: None,
        })
    }

    /// This session, joining nodes as applying `applies`, the release's.
    pub fn applying(mut self, applies: Option<crate::failure::Applies>) -> Self {
        self.applies = applies;
        self
    }

    pub fn leader_name(&self) -> &str {
        &self.leader_name
    }

    pub async fn nodes(&self) -> Result<NodesAnswer> {
        nodes_on_port(self.tunnel.local_port(), &self.api_key).await
    }

    /// Each pool volume as the cluster sees it, its size among what it says.
    pub async fn pool(&self) -> Result<PoolAnswer> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(PoolRequest {}, &self.api_key)?;
        Ok(client
            .pool(request)
            .await
            .context("Cluster/Pool RPC failed")?
            .into_inner())
    }

    pub async fn join_worker(&self, name: &str, at: &str, claims: bool) -> Result<bool> {
        self.join(
            name,
            MemberKind::Worker,
            claims,
            Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: name.to_owned(),
                    at: at.to_owned(),
                })),
            },
        )
        .await
    }

    pub async fn join_ingress(&self, name: &str, at: &str, claims: bool) -> Result<bool> {
        self.join(
            name,
            MemberKind::Ingress,
            claims,
            Learner {
                kind: Some(learner::Kind::Ingress(Ingress {
                    name: name.to_owned(),
                    at: at.to_owned(),
                })),
            },
        )
        .await
    }

    /// Joins `name`; it claims the release's rules for the node only when
    /// `claims`, the release its host runs read as the manifest's, and
    /// otherwise lets the node say them, asked again while it has not.
    async fn join(
        &self,
        name: &str,
        kind: MemberKind,
        claims: bool,
        learner: Learner,
    ) -> Result<bool> {
        let current = self.nodes().await?;
        let already_joined = current.members.iter().any(|member| {
            member_name_and_kind(member).is_some_and(|(existing, _)| existing == name)
        });
        if already_joined {
            return Ok(false);
        }

        let port = self.tunnel.local_port();
        let api_key = self.api_key.as_str();
        let applies =
            self.applies
                .filter(|_| claims)
                .map(|applies| virtax_cluster::proto::Applies {
                    from: applies.from,
                    to: applies.to,
                });
        joined_once_rules_said(name, kind, APPLIES_SAID, || {
            let learner = learner.clone();
            async move {
                let mut client = cluster_client_on_port(port).await?;
                let request = authorized_request(
                    JoinRequest {
                        node: Some(learner),
                        applies,
                    },
                    api_key,
                )?;
                Ok(client.join(request).await.map(drop))
            }
        })
        .await
    }

    pub async fn drain_worker(&self, name: &str) -> Result<Member> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            DrainRequest {
                node: name.to_owned(),
            },
            &self.api_key,
        )?;
        let response = client
            .drain(request)
            .await
            .with_context(|| format!("Cluster/Drain failed for worker '{name}'"))?;
        Ok(response.into_inner())
    }

    pub async fn undrain_worker(&self, name: &str) -> Result<Member> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            UndrainRequest {
                node: name.to_owned(),
            },
            &self.api_key,
        )?;
        let response = client
            .undrain(request)
            .await
            .with_context(|| format!("Cluster/Undrain failed for worker '{name}'"))?;
        Ok(response.into_inner())
    }

    pub async fn leave(&self, name: &str) -> Result<bool> {
        let mut client = cluster_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            LeaveRequest {
                node: name.to_owned(),
            },
            &self.api_key,
        )?;
        match client.leave(request).await {
            Ok(_) => Ok(true),
            Err(status) if status.code() == Code::NotFound => Ok(false),
            Err(status) => bail!("Cluster/Leave failed for '{name}': {status}"),
        }
    }

    /// The machines still arriving from `worker`, as the leader's state has
    /// them (see [`arriving_said`]). The list is not filtered by `on`: a
    /// machine arriving is `on` the worker it went to, while the worker it
    /// came from, named by its `arriving`, still holds it still and whole.
    pub async fn arriving_from(&self, worker: &str) -> Result<Vec<String>> {
        let mut cluster = cluster_client_on_port(self.tunnel.local_port()).await?;
        let rules = cluster
            .version(authorized_request(VersionRequest {}, &self.api_key)?)
            .await
            .context("Cluster/Version RPC failed")?
            .into_inner()
            .rules;
        let mut client = machine_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(ListRequest::default(), &self.api_key)?;
        let answer = client
            .list(request)
            .await
            .with_context(|| {
                format!("Machine/List failed asking which machines arrive from worker '{worker}'")
            })?
            .into_inner();
        arriving_said(rules, worker, &answer.machines)
    }

    /// Every range of the cluster, with each address it holds and the node
    /// that holds it.
    pub async fn ranges(&self) -> Result<Vec<virtax_cluster::proto::Range>> {
        let mut client = virtax_control_api::range::range_client::RangeClient::new(
            channel_on_port(self.tunnel.local_port()).await?,
        );
        let request = authorized_request(virtax_control_api::range::ListRequest {}, &self.api_key)?;
        Ok(client
            .list(request)
            .await
            .context("Range/List RPC failed")?
            .into_inner()
            .ranges)
    }

    pub async fn machines_on(&self, worker: &str) -> Result<Vec<String>> {
        let mut client = machine_client_on_port(self.tunnel.local_port()).await?;
        let request = authorized_request(
            ListRequest {
                on: Some(worker.to_owned()),
                ..Default::default()
            },
            &self.api_key,
        )?;
        let answer = client
            .list(request)
            .await
            .with_context(|| format!("Machine/List failed for worker '{worker}'"))?
            .into_inner();
        let mut ids: Vec<String> = answer
            .machines
            .into_iter()
            .map(|placed| placed.id)
            .collect();
        ids.sort();
        Ok(ids)
    }

    /// Initiates drain (if not already draining/drained) and waits until `Membership::Drained`.
    pub async fn drain_and_wait(&self, name: &str, why: DrainFor, timeout: Duration) -> Result<()> {
        let nodes = self.nodes().await?;
        let member = nodes
            .members
            .iter()
            .find(|m| member_name_and_kind(m) == Some((name, MemberKind::Worker)))
            .with_context(|| format!("worker '{name}' is not a cluster member"))?;

        if member.membership() == Membership::Drained {
            return Ok(());
        }

        let machines = self.machines_on(name).await?;
        check_can_drain_worker(name, why, &nodes.members, &machines)?;

        if member.membership() != Membership::Draining {
            if machines.is_empty() {
                println!("  draining worker '{name}'...");
            } else {
                println!(
                    "  draining worker '{name}' ({} machine(s): {})...",
                    machines.len(),
                    format_machine_list(&machines)
                );
            }
            let updated = self.drain_worker(name).await?;
            if updated.membership() == Membership::Drained {
                println!("  worker '{name}' is drained");
                return Ok(());
            }
        } else {
            println!("  waiting for worker '{name}' to finish draining...");
        }

        let deadline = Instant::now() + timeout;
        let mut last_seen: Option<(usize, Option<Holding>)> = Some((machines.len(), None));
        let mut last_log = Instant::now();

        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;

            let current = self.nodes().await?;
            let Some(member) = current
                .members
                .iter()
                .find(|m| member_name_and_kind(m) == Some((name, MemberKind::Worker)))
            else {
                bail!("worker '{name}' disappeared from cluster while draining");
            };

            if member.membership() == Membership::Drained {
                println!("  worker '{name}' is drained");
                return Ok(());
            }

            let remaining = self.machines_on(name).await?;
            if member.health() == Health::Dead && !remaining.is_empty() {
                bail!(
                    "worker '{name}' became dead while draining with {} machine(s) remaining ({})",
                    remaining.len(),
                    format_machine_list(&remaining)
                );
            }

            let holding = member
                .holding
                .clone()
                .filter(|holding| !(holding.disks.is_empty() && holding.arriving.is_empty()));
            let seen = (remaining.len(), holding.clone());
            if last_seen.as_ref() != Some(&seen) || last_log.elapsed() >= Duration::from_secs(30) {
                if let (true, Some(holding)) = (remaining.is_empty(), &holding) {
                    println!(
                        "  waiting for worker '{name}' to let go of {}...",
                        held_said(holding)
                    );
                } else if remaining.is_empty() {
                    println!("  waiting for worker '{name}' drain state to settle...");
                } else {
                    println!(
                        "  draining worker '{name}': {} machine(s) remaining ({})",
                        remaining.len(),
                        format_machine_list(&remaining)
                    );
                }
                last_seen = Some(seen);
                last_log = Instant::now();
            }

            if Instant::now() >= deadline
                && let (true, Some(holding)) = (remaining.is_empty(), &holding)
            {
                bail!(
                    "timed out after {}s waiting for worker '{name}' to drain: it still holds, and has not let go of, {}; worker remains in draining state (run 'vx node undrain {name}' to restore placement)",
                    timeout.as_secs(),
                    held_said(holding)
                );
            }
            if Instant::now() >= deadline {
                bail!(
                    "timed out after {}s waiting for worker '{name}' to drain ({} machine(s) remaining: {}); worker remains in draining state (run 'vx node undrain {name}' to restore placement)",
                    timeout.as_secs(),
                    remaining.len(),
                    format_machine_list(&remaining)
                );
            }
        }
    }

    /// Waits until the cluster records ingress `name` as holding each of its
    /// `addresses` that a range has, as it does at the node's first report
    /// after it joined: what it holds then, and what another node holds,
    /// which it never takes.
    pub async fn wait_for_ingress_holds(
        &self,
        name: &str,
        addresses: &[String],
        timeout: Duration,
    ) -> Result<Holds> {
        let deadline = Instant::now() + timeout;
        loop {
            let holds = holds_of(name, addresses, &self.ranges().await?);
            if holds.waiting.is_empty() {
                return Ok(holds);
            }
            if Instant::now() >= deadline {
                bail!(
                    "timed out after {}s waiting for the cluster to record ingress '{name}' holding {}: a node holds its addresses from its first report after it joined",
                    timeout.as_secs(),
                    holds.waiting.join(", ")
                );
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Whether the worker `name` is a member, alive, that has said its capacity.
    pub async fn worker_ready_now(&self, name: &str) -> Result<bool> {
        let current = self.nodes().await?;
        Ok(current
            .members
            .iter()
            .find(|m| member_name_and_kind(m) == Some((name, MemberKind::Worker)))
            .is_some_and(|member| member.health() == Health::Alive && member.cpus.is_some()))
    }

    /// Installs the license `text` in place of the cluster's: whose it is and
    /// how it stands, or the failure the cluster answered when it does not or
    /// cannot take it. The text is in no error.
    pub async fn install_license(&self, text: &str) -> Result<Result<Installed, Failure>> {
        let channel = channel_on_port(self.tunnel.local_port()).await?;
        let mut client = LicenseClient::new(channel);
        let request = authorized_request(
            InstallRequest {
                text: text.to_owned(),
            },
            &self.api_key,
        )?;
        match client.install(request).await {
            Ok(seen) => installed(&seen.into_inner()).map(Ok),
            Err(status) => match refusal(&status) {
                Some(failure) => Ok(Err(failure)),
                None => bail!(
                    "License/Install failed: {} ({:?})",
                    status.message(),
                    status.code()
                ),
            },
        }
    }

    pub async fn close(self) {
        self.tunnel.close().await;
    }
}

/// How long a control node is given to answer which rules the cluster has
/// agreed.
const RULES_PATIENCE: Duration = Duration::from_secs(15);

/// The rules the cluster has agreed, as the control node `node` answers its
/// version call; an error when it cannot be asked. Any control node will
/// do: the rules are never lowered, so a node behind the others answers
/// older rules, never newer ones.
pub async fn agreed_rules(node: &ControlNode, api_key: &str) -> Result<u32> {
    let tunnel = Tunnel::open(&node.ssh, &node.at, virtax_control_api::PORT).await?;
    let asked = async {
        let mut client = cluster_client_on_port(tunnel.local_port()).await?;
        let request = authorized_request(VersionRequest {}, api_key)?;
        let answer = tokio::time::timeout(RULES_PATIENCE, client.version(request))
            .await
            .context("no answer in time")?
            .context("Cluster/Version RPC failed")?;
        Ok::<u32, anyhow::Error>(answer.into_inner().rules)
    }
    .await;
    tunnel.close().await;
    asked
}

/// How long a run asks the control nodes which of them leads before it
/// gives up, as it waited for an election before.
pub(crate) const LEADER_BOUND: Duration = Duration::from_secs(60);

/// What control node `node` answers when asked which node leads, through a
/// tunnel of its own that is closed again.
async fn asked_of(node: &ControlNode, api_key: &str) -> Asked {
    let tunnel = match Tunnel::open(&node.ssh, &node.at, virtax_control_api::PORT).await {
        Ok(tunnel) => tunnel,
        Err(error) => return Asked::Unreached(format!("{error:#}")),
    };
    let answered = nodes_on_port(tunnel.local_port(), api_key).await;
    tunnel.close().await;
    classified(answered)
}

/// What an answer to Cluster/Nodes says of who leads: a key the node refuses
/// (Unauthenticated, PermissionDenied) apart from every other failure.
pub(crate) fn classified(answered: Result<NodesAnswer>) -> Asked {
    match answered {
        Ok(answer) => match answer.leader.filter(|leader| !leader.is_empty()) {
            Some(leader) => Asked::Leader(leader),
            None => Asked::NoLeaderYet,
        },
        Err(error) => match error
            .chain()
            .find_map(|cause| cause.downcast_ref::<Status>())
            .map(Status::code)
        {
            Some(Code::Unauthenticated | Code::PermissionDenied) => {
                Asked::Refused(format!("{error:#}"))
            }
            _ => Asked::Unreached(format!("{error:#}")),
        },
    }
}

async fn nodes_on_port(local_port: u16, api_key: &str) -> Result<NodesAnswer> {
    let mut client = cluster_client_on_port(local_port).await?;
    let request = authorized_request(NodesRequest {}, api_key)?;
    let response = client
        .nodes(request)
        .await
        .context("Cluster/Nodes RPC failed")?;
    Ok(response.into_inner())
}

async fn channel_on_port(local_port: u16) -> Result<Channel> {
    let uri = format!("http://127.0.0.1:{local_port}");
    Endpoint::from_shared(uri)?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .connect()
        .await
        .with_context(|| {
            format!("failed to connect to tunneled control API on 127.0.0.1:{local_port}")
        })
}

async fn cluster_client_on_port(local_port: u16) -> Result<ClusterClient<Channel>> {
    Ok(ClusterClient::new(channel_on_port(local_port).await?))
}

/// The most one answer of the Machine service may be: a List of every
/// machine is one message, and a cluster of thousands of machines answers more
/// than tonic's default 4 MiB.
pub(crate) const MACHINES_MOST: usize = 1 << 30;

pub(crate) async fn machine_client_on_port(local_port: u16) -> Result<MachineClient<Channel>> {
    Ok(MachineClient::new(channel_on_port(local_port).await?)
        .max_decoding_message_size(MACHINES_MOST))
}

fn authorized_request<T>(message: T, api_key: &str) -> Result<Request<T>> {
    let mut request = Request::new(message);
    let value: MetadataValue<_> = format!("Bearer {api_key}")
        .parse()
        .context("invalid authorization header value for API key")?;
    request.metadata_mut().insert("authorization", value);
    Ok(request)
}

/// A license the cluster took: whom it was given to, and how it stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Installed {
    pub licensee: String,
    pub state: &'static str,
}

pub fn installed(seen: &LicenseSeen) -> Result<Installed> {
    use license_seen::State;
    let (held, state) = match seen.state.as_ref() {
        Some(State::Valid(held)) => (held, "valid"),
        Some(State::ExpiringSoon(held)) => (held, "expiring-soon"),
        Some(State::Grace(held)) => (held, "grace"),
        Some(State::Expired(held)) => (held, "expired"),
        Some(State::None(_) | State::Rejected(_)) | None => {
            bail!("the cluster answered the license it took with none that stands")
        }
    };
    let licensee = held
        .license
        .as_ref()
        .map(|license| license.licensee.clone())
        .unwrap_or_default();
    Ok(Installed { licensee, state })
}

/// The failure a refusal of a license names, read from its detail: the
/// text not taken, or rules not agreed.
pub fn refusal(status: &tonic::Status) -> Option<Failure> {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let detail = RpcStatus::decode(status.details())
        .ok()?
        .details
        .into_iter()
        .next()?;
    let name = detail.type_url.rsplit('/').next()?;
    match name {
        "virtax.control.license.NotTaken" => {
            let not_taken =
                virtax_control_api::license::NotTaken::decode(detail.value.as_slice()).ok()?;
            Some(Failure::NotTaken {
                why: rejection(not_taken.why()),
            })
        }
        "virtax.control.machine.RulesNotAgreed" => {
            let not_agreed =
                virtax_control_api::machine::RulesNotAgreed::decode(detail.value.as_slice())
                    .ok()?;
            Some(Failure::RulesNotAgreed {
                needs: not_agreed.needs,
                agreed: not_agreed.agreed,
                waits_for: not_agreed.waits_for,
            })
        }
        _ => None,
    }
}

const fn rejection(why: virtax_control_api::license::Rejection) -> virtax_license::Rejection {
    use virtax_control_api::license::Rejection as Wire;
    use virtax_license::Rejection;
    match why {
        Wire::NotALicense => Rejection::NotALicense,
        Wire::NewerFormat => Rejection::NewerFormat,
        Wire::UnknownKey => Rejection::UnknownKey,
        Wire::BadSignature => Rejection::BadSignature,
        Wire::OtherCluster => Rejection::OtherCluster,
        Wire::UnboundEvaluation => Rejection::UnboundEvaluation,
        Wire::BadDates => Rejection::BadDates,
    }
}

/// The ids of `machines` arriving from `worker`, sorted, as a cluster that
/// agreed `rules` answers them. A machine that moved is recorded arriving
/// from the second rules on; this release's build applies none older than
/// the fifth, so the cluster's own predicate for the fifth is asked: under
/// older rules an answer with none says nothing of what the worker still
/// holds, and it is refused, never read as none arriving.
pub fn arriving_said(rules: u32, worker: &str, machines: &[Placed]) -> Result<Vec<String>> {
    if !virtax_cluster::rules::fifth_number(rules) {
        bail!(
            "the cluster has agreed rules {rules}, older than the fifth rules, the oldest this release applies, and a machine that moved is recorded arriving from the worker it left only from the second: whether a machine still arrives from worker '{worker}' cannot be asked, so the run stops before it leaves; raise the cluster's rules (update every control node and worker) and run up again"
        );
    }
    let mut ids: Vec<String> = machines
        .iter()
        .filter(|placed| {
            placed
                .arriving
                .as_ref()
                .is_some_and(|arriving| arriving.from == worker)
        })
        .map(|placed| placed.id.clone())
        .collect();
    ids.sort();
    Ok(ids)
}

/// What one control node answered when asked which node leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Asked {
    /// It named the leader.
    Leader(String),
    /// It answered and named none: an election is under way.
    NoLeaderYet,
    /// It refused the installer's API key: no other node takes it either.
    Refused(String),
    /// It could not be reached or asked, and why.
    Unreached(String),
}

/// The leader as `controls` name it, reached: each asked in turn, the
/// cluster file's order, round after round with `pause` between, until one
/// names a leader that `reach` then reaches, or `bound` has passed. Each ask
/// and each reach has only the time left of `bound`. A node that cannot be
/// reached, names no leader yet, or names one that cannot be reached, is
/// passed over for the next. A key one node refuses is asked of the next: a
/// node still catching up may refuse a key the cluster has, so the key is
/// given up only once a second node refuses it too, or none is left to ask.
/// What `reach` gave, and the leader's name.
pub(crate) async fn leader_among<Ask, Asking, Reach, Reaching, Reached>(
    controls: &[String],
    mut ask: Ask,
    mut reach: Reach,
    bound: Duration,
    pause: Duration,
) -> Result<(Reached, String)>
where
    Ask: FnMut(usize) -> Asking,
    Asking: Future<Output = Asked>,
    Reach: FnMut(String) -> Reaching,
    Reaching: Future<Output = std::result::Result<Reached, String>>,
{
    if controls.is_empty() {
        bail!("cluster has no control nodes to connect to");
    }
    let began = Instant::now();
    let left = || bound.saturating_sub(began.elapsed());
    let mut last: Vec<String> = vec![String::from("not asked"); controls.len()];
    let mut refused: Vec<(usize, String)> = Vec::new();
    loop {
        for (at, said) in last.iter_mut().enumerate() {
            let asked = match tokio::time::timeout(left(), ask(at)).await {
                Ok(asked) => asked,
                Err(_) => Asked::Unreached(String::from("no answer within the time left")),
            };
            match asked {
                Asked::Leader(leader) => {
                    match tokio::time::timeout(left(), reach(leader.clone())).await {
                        Ok(Ok(reached)) => return Ok((reached, leader)),
                        Ok(Err(why)) => {
                            *said = format!(
                                "it names {leader} as the leader, which cannot be reached: {why}"
                            );
                        }
                        Err(_) => {
                            *said = format!(
                                "it names {leader} as the leader, which was not reached within the time left"
                            );
                        }
                    }
                }
                Asked::Refused(why) => {
                    if !refused.iter().any(|(seen, _)| *seen == at) {
                        refused.push((at, why.clone()));
                    }
                    if let [(only, why)] = refused.as_slice()
                        && controls.len() == 1
                    {
                        bail!(
                            "control node '{}' refused the installer's API key ({why}), and the cluster file names no other control node to ask: the state's api-key is not one that node takes",
                            controls[*only]
                        );
                    }
                    if let [(first, first_why), (second, second_why), ..] = refused.as_slice() {
                        bail!(
                            "control nodes '{}' ({first_why}) and '{}' ({second_why}) both refused the installer's API key: the state's api-key is not one they take",
                            controls[*first],
                            controls[*second]
                        );
                    }
                    *said = format!("it refused the installer's API key: {why}");
                }
                Asked::NoLeaderYet => *said = String::from("it answers and names no leader yet"),
                Asked::Unreached(why) => *said = why,
            }
            if left().is_zero() {
                break;
            }
        }
        if left().is_zero() {
            let said: Vec<String> = controls
                .iter()
                .zip(&last)
                .map(|(name, why)| format!("{name}: {why}"))
                .collect();
            bail!(
                "no control node named a leader that could be reached within {}s: {}",
                bound.as_secs(),
                said.join("; ")
            );
        }
        tokio::time::sleep(pause.min(left())).await;
    }
}

/// What a draining worker still holds, as its holding names it, in the
/// words of its drain's wait: "2 disk(s) (dsk-a, dsk-b) and 1 machine(s)
/// arriving from it (mch-1)", each half only when it has any.
pub(crate) fn held_said(holding: &Holding) -> String {
    let mut halves = Vec::new();
    if !holding.disks.is_empty() {
        halves.push(format!(
            "{} disk(s) ({})",
            holding.disks.len(),
            holding.disks.join(", ")
        ));
    }
    if !holding.arriving.is_empty() {
        halves.push(format!(
            "{} machine(s) arriving from it ({})",
            holding.arriving.len(),
            holding.arriving.join(", ")
        ));
    }
    halves.join(" and ")
}

/// What the cluster's `ranges` say of ingress `node`'s `addresses`, each
/// once for every range whose blocks have it, as the cluster takes a node's
/// holds: those it holds, those it does not hold yet, and those another node
/// holds (with that node), which it never takes.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Holds {
    pub(crate) held: Vec<String>,
    pub(crate) waiting: Vec<String>,
    pub(crate) another: Vec<(String, String)>,
}

// The blocks are the control nodes' configuration's, as Range/List answers
// them, and the holders the state's. While a range the file narrowed has not
// reached the control nodes yet, an address the file no longer gives may be
// waited for: the wait then fails after a minute naming it, never silently.
pub(crate) fn holds_of(
    node: &str,
    addresses: &[String],
    ranges: &[virtax_cluster::proto::Range],
) -> Holds {
    let mut holds = Holds::default();
    let parsed = |text: &str| {
        text.split_once('/')
            .map_or(text, |(address, _)| address)
            .parse::<std::net::IpAddr>()
            .ok()
    };
    for address in addresses.iter().filter_map(|text| parsed(text)) {
        for range in ranges {
            let has = range
                .blocks
                .iter()
                .filter_map(|block| crate::render::Block::parse(block).ok())
                .any(|block| block.contains(address));
            if !has {
                continue;
            }
            let holders: Vec<&str> = range
                .held
                .iter()
                .filter(|held| parsed(&held.address) == Some(address))
                .map(|held| held.by.as_str())
                .collect();
            let said = address.to_string();
            if holders.contains(&node) {
                holds.held.push(said);
            } else if let Some(by) = holders.first() {
                holds.another.push((said, (*by).to_owned()));
            } else {
                holds.waiting.push(said);
            }
        }
    }
    for list in [&mut holds.held, &mut holds.waiting] {
        list.sort();
        list.dedup();
    }
    holds.another.sort();
    holds.another.dedup();
    holds
}

#[cfg(test)]
#[path = "holds_tests.rs"]
mod holds_tests;
