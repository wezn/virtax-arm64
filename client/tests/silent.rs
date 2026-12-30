use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{TcpListenerStream, WatchStream};
use tonic::codegen::BoxStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use virtax_client::Control;
use virtax_client::api::cluster::cluster_server::{Cluster, ClusterServer};
use virtax_client::api::cluster::{LeadershipAnswer, LeadershipRequest, NodesAnswer, NodesRequest};
use virtax_client::{Services, reach_addresses};

/// The most a node gone silent may go on being called: the pings' interval
/// and their timeout, and some room.
const CALLED_NO_MORE_WITHIN: Duration = Duration::from_secs(10);

struct Fake {
    me: Control,
    leader: watch::Receiver<Option<Control>>,
}

#[tonic::async_trait]
impl Cluster for Fake {
    async fn nodes(&self, _: Request<NodesRequest>) -> Result<Response<NodesAnswer>, Status> {
        Ok(Response::new(NodesAnswer {
            controls: vec![self.me.clone()],
            members: Vec::new(),
            leader: None,
        }))
    }

    async fn leadership(
        &self,
        _: Request<LeadershipRequest>,
    ) -> Result<Response<BoxStream<LeadershipAnswer>>, Status> {
        let leaders = WatchStream::new(self.leader.clone()).filter_map(|leader| {
            leader.map(|leader| {
                Ok(LeadershipAnswer {
                    leader: Some(leader),
                })
            })
        });
        Ok(Response::new(Box::pin(leaders)))
    }
}

/// A node that can go silent: its connections stay open, and nothing more
/// is read from them or written to them, as of a host powered off or cut
/// from the network without a word.
struct Node {
    me: Control,
    silent: watch::Sender<bool>,
}

fn address(at: &str) -> SocketAddr {
    SocketAddr::new(at.parse().expect("an IP address"), virtax_client::api::PORT)
}

/// Copies `from` to `to` until `silent` is said: then it reads and writes
/// nothing more, and keeps both open.
async fn carried(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut silent: watch::Receiver<bool>,
) {
    let mut buffer = vec![0; 64 * 1024];
    loop {
        if *silent.borrow() {
            break;
        }
        tokio::select! {
            read = from.read(&mut buffer) => match read {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    if to.write_all(&buffer[..read]).await.is_err() {
                        return;
                    }
                }
            },
            _ = silent.changed() => {}
        }
    }
    let _kept = (from, to);
    std::future::pending::<()>().await;
}

async fn start(names: &[(&str, &str)], leader: &watch::Sender<Option<Control>>) -> Vec<Node> {
    let mut nodes = Vec::new();
    for (name, at) in names {
        let me = Control {
            name: (*name).to_owned(),
            at: (*at).to_owned(),
            ..Default::default()
        };
        let inner = TcpListener::bind(SocketAddr::new(at.parse().expect("an IP address"), 0))
            .await
            .expect("a port for the node itself");
        let inner_at = inner.local_addr().expect("its address");
        tokio::spawn(
            Server::builder()
                .add_service(ClusterServer::new(Fake {
                    me: me.clone(),
                    leader: leader.subscribe(),
                }))
                .serve_with_incoming(TcpListenerStream::new(inner)),
        );
        let outer = TcpListener::bind(address(at))
            .await
            .expect("a loopback address to listen on");
        let (silent, _) = watch::channel(false);
        let quiet = silent.clone();
        tokio::spawn(async move {
            while let Ok((caller, _)) = outer.accept().await {
                let Ok(node) = TcpStream::connect(inner_at).await else {
                    continue;
                };
                let (caller_reads, caller_writes) = caller.into_split();
                let (node_reads, node_writes) = node.into_split();
                tokio::spawn(carried(caller_reads, node_writes, quiet.subscribe()));
                tokio::spawn(carried(node_reads, caller_writes, quiet.subscribe()));
            }
        });
        nodes.push(Node { me, silent });
    }
    nodes
}

async fn answered(services: &mut Services) -> Result<String, Status> {
    let answer = services.cluster.nodes(NodesRequest {}).await?.into_inner();
    Ok(answer
        .controls
        .into_iter()
        .next()
        .map(|control| control.name)
        .unwrap_or_default())
}

/// Calls until one is answered by `name`, each within the bound; answers
/// how long it took from the first.
async fn moved_to(services: &mut Services, name: &str) -> Duration {
    let started = Instant::now();
    loop {
        assert!(
            started.elapsed() < CALLED_NO_MORE_WITHIN,
            "calls did not move to {name} within {CALLED_NO_MORE_WITHIN:?}"
        );
        let asked = tokio::time::timeout(CALLED_NO_MORE_WITHIN, answered(services))
            .await
            .expect("a call is answered or refused within the bound, never held");
        if asked.as_deref().is_ok_and(|answered| answered == name) {
            return started.elapsed();
        }
    }
}

async fn eventually(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("it to happen within ten seconds");
}

/// A control node that goes silent without a word is called no more within
/// a few seconds: calls are answered by another node of known.
#[tokio::test]
async fn a_node_gone_silent_is_called_no_more_and_another_answers() {
    let (leader, _) = watch::channel(None);
    let nodes = start(&[("one", "127.78.1.1"), ("two", "127.78.1.2")], &leader).await;
    let mut services = reach_addresses(
        nodes.iter().map(|node| address(&node.me.at)).collect(),
        None,
    );
    assert_eq!(answered(&mut services).await.expect("an answer"), "one");

    nodes[0].silent.send_replace(true);

    moved_to(&mut services, "two").await;
    for _ in 0..12 {
        let asked = tokio::time::timeout(Duration::from_secs(3), answered(&mut services))
            .await
            .expect("answered within three seconds");
        assert_eq!(asked.expect("an answer"), "two");
    }
}

/// A leader that goes silent is no longer the leader: calls go where they
/// go while none leads, and to the new leader once one is told of.
#[tokio::test]
async fn a_leader_gone_silent_is_led_no_more() {
    let (leader, _) = watch::channel(None);
    let nodes = start(
        &[
            ("one", "127.78.2.1"),
            ("two", "127.78.2.2"),
            ("three", "127.78.2.3"),
        ],
        &leader,
    )
    .await;
    let mut services = reach_addresses(
        nodes.iter().map(|node| address(&node.me.at)).collect(),
        None,
    );
    leader.send_replace(Some(nodes[0].me.clone()));
    eventually(|| services.leading().as_ref() == Some(&nodes[0].me)).await;
    assert_eq!(answered(&mut services).await.expect("an answer"), "one");

    nodes[0].silent.send_replace(true);
    eventually(|| services.leading().is_none()).await;
    leader.send_replace(Some(nodes[2].me.clone()));
    eventually(|| services.leading().as_ref() == Some(&nodes[2].me)).await;

    for _ in 0..6 {
        let asked = tokio::time::timeout(Duration::from_secs(3), answered(&mut services))
            .await
            .expect("answered within three seconds");
        assert_eq!(asked.expect("an answer"), "three");
    }
}
