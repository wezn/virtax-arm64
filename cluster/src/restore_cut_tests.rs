//! A node taking in the state a leader sends it row by row, whose sender
//! goes without a word halfway, as one whose host loses its power: the node
//! gives that state up once no next piece has come for its bound, and a
//! later leader's send of the state goes through.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use openraft::async_runtime::watch::WatchReceiver;
use openraft::type_config::alias::SnapshotMetaOf;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;

use crate::proto::replica_client::ReplicaClient;
use crate::proto::replica_server::ReplicaServer;
use crate::proto::restore_piece::Piece;
use crate::proto::{RestoreHeader, RestorePiece, RestoredRow, RestoredRows};
use crate::raft::Types;
use crate::{Cluster, Common, Node};

fn common() -> Common {
    toml::from_str(
        "controls = [{ name = \"ctl-0\", at = \"127.0.9.1\" }]\nkek = \"kek\"\nnode_key = \"node key\"",
    )
    .expect("the configuration reads")
}

/// The header of a state sent row by row, as a leader of `cluster`'s vote
/// sends it, at what `cluster` has applied.
fn header(cluster: &Cluster) -> RestoreHeader {
    let raft = cluster.raft.as_ref().expect("a control node keeps a copy");
    let metrics = raft.metrics().borrow_watched().clone();
    let meta = SnapshotMetaOf::<Types> {
        last_log_id: metrics.last_applied,
        last_membership: metrics.membership_config.as_ref().clone(),
    };
    let (_, state) = cluster.repository().agreed();
    RestoreHeader {
        raft: serde_json::to_vec(&(metrics.vote, meta)).expect("written"),
        at: 0,
        rules: crate::rules_of(&state),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_state_whose_sender_goes_halfway_is_given_up_and_a_later_send_goes_through() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common();
    let control = common.controls[0].clone();
    let cluster = Arc::new(
        Cluster::start(Node::Control(control), common, keep.path())
            .await
            .expect("the control node starts"),
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        while !cluster.is_leader() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it leads");
    // Raised, as a cluster that sends its state row by row.
    for change in [
        crate::proto::change::Change::Identify(crate::proto::Identify { id: vec![6; 16] }),
        crate::proto::change::Change::SetLicense(crate::proto::SetLicense {
            text: Some(String::from("virtax-lic1_rows")),
        }),
        crate::proto::change::Change::RaiseRules(crate::proto::RaiseRules {
            controls: Vec::new(),
            to: 5,
            judged: Vec::new(),
        }),
    ] {
        let change = crate::proto::Change {
            change: Some(change),
        };
        tokio::time::timeout(Duration::from_secs(20), async {
            while cluster.proposer().propose(change.clone()).await.is_err() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("agreed");
    }
    assert!(crate::rules::fifth_number(crate::rules_of(
        &cluster.repository().agreed().1
    )));
    let replica = crate::replica::Replica::new(
        cluster.raft.clone(),
        Arc::clone(&cluster.heard),
        cluster.receiving.clone().map(crate::replica::Receiving::at),
    );
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("a port");
    let at = listener.local_addr().expect("its address");
    let stop = CancellationToken::new();
    tokio::spawn({
        let stop = stop.clone();
        async move {
            Server::builder()
                .add_service(ReplicaServer::new(replica))
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    stop.cancelled_owned(),
                )
                .await
        }
    });
    let mut first = ReplicaClient::connect(format!("http://{at}"))
        .await
        .expect("connected");
    let mut later = first.clone();

    // The first sender sends the header and one piece of rows, then nothing
    // more, its call held open: the host it ran on is gone.
    let (sending, sent) = tokio::sync::mpsc::channel(4);
    sending
        .send(RestorePiece {
            piece: Some(Piece::Header(header(&cluster))),
        })
        .await
        .expect("sent");
    sending
        .send(RestorePiece {
            piece: Some(Piece::Rows(RestoredRows {
                rows: vec![RestoredRow {
                    kind: String::from("networks"),
                    key: b"net-cut".to_vec(),
                    record: Vec::new(),
                }],
            })),
        })
        .await
        .expect("sent");
    let began = Instant::now();
    let cut = tokio::spawn(async move {
        first
            .restore_rows(tokio_stream::wrappers::ReceiverStream::new(sent))
            .await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // A later leader sends the whole state.
    let (_, state) = cluster.repository().agreed();
    let whole = crate::raft::pieces(state, header(&cluster));
    let answered = tokio::time::timeout(
        crate::replica::NEXT_PIECE + Duration::from_secs(15),
        later.restore_rows(whole),
    )
    .await;
    let took = began.elapsed();
    let answered = answered.expect("a later leader's send of the state goes through");
    assert!(answered.is_ok(), "and is answered: {answered:?}");
    let cut = cut.await.expect("the first call ends");
    let refused = cut.expect_err("the state cut halfway is given up");
    assert_eq!(refused.code(), tonic::Code::DeadlineExceeded, "{refused:?}");
    assert!(
        took >= crate::replica::NEXT_PIECE,
        "the later send waited for the first to be given up: {took:?}"
    );
    drop(sending);
    stop.cancel();
    cluster.stop().await;
}
