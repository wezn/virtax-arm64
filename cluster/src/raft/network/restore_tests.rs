//! How a node sends a snapshot: row by row, in pieces of at most a mebibyte
//! between a header and a trailer that sums them; to a peer whose build
//! takes no state row by row, nothing, and it says why.

use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use openraft::type_config::alias::{CommittedLeaderIdOf, LogIdOf, SnapshotMetaOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use super::*;
use crate::proto::{LearnAnswer, RestoreAnswer, RestoreRequest, VoteAnswer, replica_server};
use crate::state::{Accounts, PIECE_BYTES, State, Summed};

/// A peer that keeps what came: "whole", or "rows" when the pieces were in
/// order, within their size and summed as the trailer says. One of an
/// older build takes no rows.
struct Restoring {
    rows: bool,
    came: Arc<Mutex<Vec<String>>>,
}

fn answered(vote: VoteOf<Types>) -> Result<Vec<u8>, Status> {
    serde_json::to_vec(&Ok::<SnapshotResponse<Types>, String>(
        SnapshotResponse::new(vote),
    ))
    .map_err(|error| Status::internal(error.to_string()))
}

fn vote() -> VoteOf<Types> {
    VoteOf::<Types>::from_leader_id(CommittedLeaderIdOf::<Types>::new(2, 7), true)
}

#[tonic::async_trait]
impl replica_server::Replica for Restoring {
    async fn learn(&self, _: Request<LearnRequest>) -> Result<Response<LearnAnswer>, Status> {
        Err(Status::unimplemented("not here"))
    }

    async fn vote(&self, _: Request<Asked>) -> Result<Response<VoteAnswer>, Status> {
        Err(Status::unimplemented("not here"))
    }

    async fn restore(
        &self,
        request: Request<RestoreRequest>,
    ) -> Result<Response<RestoreAnswer>, Status> {
        let request = request.into_inner();
        State::decode(&request.state)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        self.came
            .lock()
            .expect("not poisoned")
            .push(String::from("whole"));
        Ok(Response::new(RestoreAnswer {
            at: request.at,
            raft: answered(vote())?,
        }))
    }

    async fn restore_rows(
        &self,
        request: Request<tonic::Streaming<RestorePiece>>,
    ) -> Result<Response<RestoreAnswer>, Status> {
        if !self.rows {
            return Err(Status::unimplemented("an older build"));
        }
        let mut pieces = request.into_inner();
        let mut came = Vec::new();
        while let Some(piece) = pieces.message().await? {
            came.push(
                piece
                    .piece
                    .ok_or_else(|| Status::invalid_argument("empty"))?,
            );
        }
        let header = match came.first() {
            Some(Piece::Header(header)) => header.clone(),
            _ => return Err(Status::invalid_argument("no header first")),
        };
        let Some(Piece::Trailer(trailer)) = came.last() else {
            return Err(Status::invalid_argument("no trailer last"));
        };
        let mut summed = Summed::new();
        let mut rows = 0u64;
        for piece in &came[1..came.len() - 1] {
            let Piece::Rows(piece) = piece else {
                return Err(Status::invalid_argument(
                    "a header or trailer among the rows",
                ));
            };
            let bytes: usize = piece
                .rows
                .iter()
                .map(|row| row.kind.len() + row.key.len() + row.record.len())
                .sum();
            let last = piece
                .rows
                .last()
                .map_or(0, |row| row.kind.len() + row.key.len() + row.record.len());
            if bytes - last >= PIECE_BYTES {
                return Err(Status::invalid_argument(format!(
                    "a piece of {bytes} bytes"
                )));
            }
            for row in &piece.rows {
                summed.add(&row.kind, &row.key, &row.record);
                rows += 1;
            }
        }
        let counted: u64 = trailer.counts.iter().map(|count| count.rows).sum();
        if counted != rows || summed.finish() != trailer.sha256 {
            return Err(Status::invalid_argument("the trailer says otherwise"));
        }
        self.came
            .lock()
            .expect("not poisoned")
            .push(format!("rows in {} pieces", came.len() - 2));
        Ok(Response::new(RestoreAnswer {
            at: header.at,
            raft: answered(vote())?,
        }))
    }
}

fn state(rules: u32, accounts: u64) -> State {
    let mut state = State::from(crate::proto::State {
        rules,
        ..Default::default()
    });
    for n in 0..accounts {
        let Ok(_) = state.put::<Accounts>(crate::proto::AcmeAccount {
            issuer: format!("i{n:06}"),
            directory: String::from("d"),
            credentials: vec![7; 1024],
        });
    }
    let _ = state.take_touched();
    state
}

/// What a peer that takes rows (or not) was sent for `state`.
async fn sent(d: u8, rows: bool, state: State) -> Result<Vec<String>, String> {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let at = std::net::Ipv4Addr::new(127, b, c, d);
    let came = Arc::new(Mutex::new(Vec::new()));
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(
            replica_server::ReplicaServer::new(Restoring {
                rows,
                came: Arc::clone(&came),
            })
            .max_decoding_message_size(LARGEST_MESSAGE),
        ),
        SocketAddr::new(at.into(), ports::REPLICA),
        stop.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let rules = crate::rules_of(&state);
    let mut network = Network::new(NodeProof::new(None).expect("a key a call can carry"))
        .following(Arc::new(AtomicU32::new(rules)));
    let mut peer = network.new_client(1, &BasicNode::new(at.to_string())).await;
    let snapshot = Snapshot::Version(Arc::new(state));
    let snapshot = SnapshotOf::<Types, Snapshot> {
        meta: SnapshotMetaOf::<Types> {
            last_log_id: Some(LogIdOf::<Types>::new(
                CommittedLeaderIdOf::<Types>::new(2, 7),
                40,
            )),
            last_membership: Default::default(),
        },
        snapshot,
    };
    let sent = peer
        .full_snapshot(
            vote(),
            snapshot,
            std::future::pending::<ReplicationClosed>(),
            RPCOption::new(Duration::from_secs(30)),
        )
        .await
        .map(drop)
        .map_err(|error| error.to_string());
    stop.cancel();
    sent.map(|()| came.lock().expect("not poisoned").clone())
}

#[tokio::test]
async fn from_rules_five_a_snapshot_goes_row_by_row_in_pieces_of_at_most_a_mebibyte() {
    assert_eq!(
        sent(243, true, state(5, 2_500)).await.expect("installed"),
        ["rows in 3 pieces"],
        "2,500 rows of 1,056 bytes go in two full pieces of 993 rows and a third with the rest"
    );
}

#[tokio::test]
async fn a_peer_whose_build_takes_no_rows_is_sent_nothing_and_told_why() {
    let refused = sent(244, false, state(5, 10))
        .await
        .expect_err("nothing is sent whole");
    assert!(refused.contains("takes no state row by row"), "{refused}");
}
