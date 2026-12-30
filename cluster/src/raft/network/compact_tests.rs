//! What a node sends a peer, text or compact: compact only once its own
//! state is at rules 3 and only while the peer's last answer said it reads
//! compact entries; a peer that stops saying it (given another build) is sent
//! text again from the next request on.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use openraft::entry::RaftEntry;
use openraft::type_config::alias::{CommittedLeaderIdOf, EntryOf, LogIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use super::*;
use crate::proto::{
    LearnAnswer, RestoreAnswer, RestoreRequest, VoteAnswer, VoteRequest as Asked, replica_server,
};
use crate::raft::{Appended, Proposal};

/// A peer that answers each learn with the next of `says` (whether it reads
/// compact entries) and keeps, for each, whether the entries came compact.
struct Answering {
    says: Mutex<VecDeque<bool>>,
    came: Arc<Mutex<Vec<&'static str>>>,
}

#[tonic::async_trait]
impl replica_server::Replica for Answering {
    async fn learn(&self, request: Request<LearnRequest>) -> Result<Response<LearnAnswer>, Status> {
        let request = request.into_inner();
        let rpc: AppendEntriesRequest<Types> = serde_json::from_slice(&request.raft)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let came = match (request.entries.is_empty(), rpc.entries.is_empty()) {
            (false, true) => "compact",
            (true, false) => "text",
            _ => "mixed or empty",
        };
        self.came.lock().expect("not poisoned").push(came);
        let says = self
            .says
            .lock()
            .expect("not poisoned")
            .pop_front()
            .unwrap_or(false);
        Ok(Response::new(LearnAnswer {
            at: 0,
            raft: serde_json::to_vec(&Ok::<Appended, String>(Appended::Done(None)))
                .map_err(|error| Status::internal(error.to_string()))?,
            reads_compact: says,
        }))
    }

    async fn restore(
        &self,
        _request: Request<RestoreRequest>,
    ) -> Result<Response<RestoreAnswer>, Status> {
        Err(Status::unimplemented("not here"))
    }

    async fn vote(&self, _request: Request<Asked>) -> Result<Response<VoteAnswer>, Status> {
        Err(Status::unimplemented("not here"))
    }
}

fn request() -> AppendEntriesRequest<Types> {
    AppendEntriesRequest {
        vote: VoteOf::<Types>::from_leader_id(CommittedLeaderIdOf::<Types>::new(1, 7), true),
        prev_log_id: None,
        leader_commit: None,
        entries: (1..=3)
            .map(|index| {
                EntryOf::<Types>::new_normal(
                    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index),
                    Proposal {
                        from: String::from("ctl-0"),
                        change: vec![7; 40],
                        trace: None,
                    },
                )
            })
            .collect(),
    }
}

/// What a node at `rules` sends, request by request, to a peer that answers
/// with `says`.
async fn sent(d: u8, rules: u32, says: &[bool]) -> Vec<&'static str> {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let at = std::net::Ipv4Addr::new(127, b, c, d);
    let came = Arc::new(Mutex::new(Vec::new()));
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(replica_server::ReplicaServer::new(
            Answering {
                says: Mutex::new(says.iter().copied().collect()),
                came: Arc::clone(&came),
            },
        )),
        SocketAddr::new(at.into(), ports::REPLICA),
        stop.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut network = Network::new(NodeProof::new(None).expect("a key a call can carry"))
        .following(Arc::new(AtomicU32::new(rules)));
    let mut peer = network.new_client(1, &BasicNode::new(at.to_string())).await;
    for _ in says {
        peer.append_entries(request(), RPCOption::new(Duration::from_secs(5)))
            .await
            .expect("answered")
            .expect("appended");
    }
    stop.cancel();
    came.lock().expect("not poisoned").clone()
}

#[tokio::test]
async fn compact_entries_go_only_to_a_peer_whose_last_answer_said_it_reads_them() {
    assert_eq!(
        sent(241, 3, &[true, true, false, true, true]).await,
        ["text", "compact", "compact", "text", "compact"],
        "the first request is text; then each follows the answer before it, so a peer given a \
         build that no longer says it gets text from the next request on"
    );
}

#[tokio::test]
async fn a_node_not_yet_at_rules_three_sends_text_whatever_the_peer_says() {
    assert_eq!(
        sent(242, 2, &[true, true, true]).await,
        ["text", "text", "text"]
    );
}
