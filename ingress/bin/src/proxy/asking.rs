use std::time::Duration;

use tokio::sync::watch;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use virtax_cluster::apply::Outcome;
use virtax_cluster::proof::{Carry, NodeProof};
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{self, NotHibernated, ProposeRequest, WakeForHost, change};
use virtax_cluster::{Control, NodeName, ports, raft};
use virtax_machine::MachineId;

use super::wake::{Asked, Asker, NotTaken, WAKING};
use crate::state::HostId;

const NOT_HIBERNATED: &str = "virtax.cluster.NotHibernated";
/// How long one control node may take to answer a wake: one that does not
/// answer is passed over for the next. Asking twice is harmless, since a
/// machine already waking is not hibernated.
const ASKING_ONE: Duration = Duration::from_secs(2);
/// How long the asking may take in all: well inside the [`WAKING`] for which
/// a host holds its connections, so that the machine has the rest to start.
const ASKING: Duration = Duration::from_secs(5);
const _: () =
    assert!(ASKING.as_millis() < WAKING.as_millis() && ASKING_ONE.as_millis() < ASKING.as_millis());

/// Asks the cluster to wake a host's machine with a change this node
/// proposes, as it proposes its other reports, with its own proof.
pub struct Asking {
    from: NodeName,
    controls: Vec<(Control, NodesClient<InterceptedService<Channel, Carry>>)>,
    leading: watch::Receiver<Option<u64>>,
}

impl Asking {
    pub fn new(
        from: NodeName,
        controls: &[Control],
        proof: NodeProof,
        leading: watch::Receiver<Option<u64>>,
    ) -> Self {
        let controls = controls
            .iter()
            .filter_map(|control| {
                match virtax_program::node_channel(control.at.as_str(), ports::NODES) {
                    Ok(channel) => Some((
                        control.clone(),
                        NodesClient::with_interceptor(channel, proof.carry()),
                    )),
                    Err(error) => {
                        tracing::warn!(control = %control.name, %error, "cannot reach a control node");
                        None
                    }
                }
            })
            .collect();
        Self {
            from,
            controls,
            leading,
        }
    }
}

impl Asker for Asking {
    fn wake(&self, machine: &MachineId, host: &HostId) -> Asked {
        let leader = *self.leading.borrow();
        let mut clients: Vec<_> = self.controls.clone();
        clients.sort_by_key(|(control, _)| Some(raft::id(&control.name)) != leader);
        let request = ProposeRequest {
            from: self.from.to_string(),
            change: Some(proto::Change {
                change: Some(change::Change::WakeForHost(WakeForHost {
                    host: host.to_string(),
                    machine: machine.to_string(),
                })),
            }),
            trace: None,
        };
        let asking = async move {
            let mut last = String::from("no control node is known");
            for (control, mut client) in clients {
                let answered =
                    tokio::time::timeout(ASKING_ONE, client.propose(request.clone())).await;
                let Ok(answered) = answered else {
                    tracing::debug!(control = %control.name, "a control node did not answer the wake in time");
                    last = format!("{} did not answer in time", control.name);
                    continue;
                };
                match answered {
                    Ok(answer) => {
                        let outcome: Option<Outcome> =
                            serde_json::from_slice(&answer.into_inner().outcome).ok();
                        return match outcome {
                            Some(Outcome::Refused(refusal))
                                if refusal.detail_type == NOT_HIBERNATED =>
                            {
                                let machine = refusal
                                    .decode::<NotHibernated>()
                                    .map(|found| found.machine)
                                    .unwrap_or_default();
                                tracing::debug!(%machine, "the machine is waking already");
                                Ok(())
                            }
                            Some(Outcome::Refused(refusal)) => {
                                Err(NotTaken::Refused(refusal.reason))
                            }
                            Some(Outcome::Done(_)) | None => Ok(()),
                        };
                    }
                    Err(status) => {
                        tracing::debug!(control = %control.name, %status, "a control node did not take the wake");
                        last = status.message().to_owned();
                    }
                }
            }
            Err(NotTaken::Unanswered(last))
        };
        Box::pin(async move {
            tokio::time::timeout(ASKING, asking)
                .await
                .unwrap_or_else(|_| {
                    Err(NotTaken::Unanswered(
                        "no control node answered in time".to_owned(),
                    ))
                })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;
    use tonic::{Request, Response, Status};
    use virtax_cluster::proto::{ProposeAnswer, nodes_server};

    use super::*;

    /// This test process's own addresses on loopback, one prefix for all.
    static PREFIX: std::sync::LazyLock<Ipv4Addr> =
        std::sync::LazyLock::new(virtax_program::testing::loopback);

    fn at(d: u8) -> Ipv4Addr {
        let [_, b, c, _] = PREFIX.octets();
        Ipv4Addr::new(127, b, c, d)
    }

    fn control(n: u8, d: u8) -> Control {
        Control {
            name: format!("ctl-{n}").into(),
            at: at(d).to_string().into(),
        }
    }

    /// A control node that takes every connection and answers nothing.
    fn silent(d: u8) -> std::net::TcpListener {
        std::net::TcpListener::bind(SocketAddr::new(at(d).into(), ports::NODES))
            .expect("the silent control node listens")
    }

    struct Takes(mpsc::UnboundedSender<ProposeRequest>);

    #[tonic::async_trait]
    impl nodes_server::Nodes for Takes {
        async fn propose(
            &self,
            request: Request<ProposeRequest>,
        ) -> Result<Response<ProposeAnswer>, Status> {
            self.0
                .send(request.into_inner())
                .map_err(|_| Status::internal("nobody listens"))?;
            Ok(Response::new(ProposeAnswer {
                at: 1,
                outcome: Vec::new(),
            }))
        }
    }

    fn taking(d: u8, stop: &CancellationToken) -> mpsc::UnboundedReceiver<ProposeRequest> {
        let (took, taken) = mpsc::unbounded_channel();
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder()
                .add_service(nodes_server::NodesServer::new(Takes(took))),
            SocketAddr::new(at(d).into(), ports::NODES),
            stop.clone(),
        ));
        taken
    }

    fn asking(controls: &[Control], leader: Option<&Control>) -> Asking {
        let (_, leading) = watch::channel(leader.map(|leader| raft::id(&leader.name)));
        Asking::new(
            NodeName::from("ingress-0".to_owned()),
            controls,
            NodeProof::default(),
            leading,
        )
    }

    fn wake(asking: &Asking) -> Asked {
        asking.wake(&MachineId::from("mch_a"), &HostId::from("hst_a"))
    }

    #[tokio::test]
    async fn a_silent_leader_is_passed_over_for_the_next_control_node() {
        let stop = CancellationToken::new();
        let _silent = silent(60);
        let mut taken = taking(61, &stop);
        let controls = [control(0, 60), control(1, 61)];
        let asking = asking(&controls, Some(&controls[0]));
        tokio::time::sleep(Duration::from_millis(100)).await;

        let started = std::time::Instant::now();
        let woken = wake(&asking).await;
        assert_eq!(woken, Ok(()));
        assert!(
            started.elapsed() < ASKING_ONE + Duration::from_secs(1),
            "the silent leader held the wake for {:?}",
            started.elapsed()
        );
        let request = taken
            .try_recv()
            .expect("the next control node takes the wake");
        assert_eq!(
            request.change.and_then(|change| change.change),
            Some(change::Change::WakeForHost(WakeForHost {
                host: "hst_a".into(),
                machine: "mch_a".into(),
            }))
        );
        stop.cancel();
    }

    #[tokio::test]
    async fn when_no_control_node_answers_the_wake_fails_inside_the_time_a_host_holds_its_connections()
     {
        let silents: Vec<_> = (62..65).map(silent).collect();
        let controls = [control(0, 62), control(1, 63), control(2, 64)];
        let asking = asking(&controls, None);

        let started = std::time::Instant::now();
        let woken = wake(&asking).await;
        assert!(woken.is_err(), "nothing took the wake");
        let took = started.elapsed();
        assert!(
            took >= ASKING - Duration::from_millis(100) && took < WAKING,
            "the asking ends after {ASKING:?} in all, not after {took:?}"
        );
        drop(silents);
    }
}
