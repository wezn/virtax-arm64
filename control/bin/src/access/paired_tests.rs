use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tonic::Status;
use virtax_cluster::proto::{ApprovedPairing, WaitingPairing};

use super::{PairedWaits, UNSEEN_AT_ONCE, no_such_pairing, taken_once_approved};

/// Where a pairing stands: not there, waiting, or approved.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Stands {
    Gone,
    Waiting,
    Approved,
}

/// A control node whose copy of the state (`seen`) may be behind the
/// leader's; it catches up while it waits for a pairing to appear. While it
/// waits for a pairing it has as waiting, the person approves it.
struct Follower {
    seen: Cell<Stands>,
    leader: Cell<Stands>,
    taken: Cell<usize>,
}

impl Follower {
    fn new(seen: Stands, leader: Stands) -> Self {
        Self {
            seen: Cell::new(seen),
            leader: Cell::new(leader),
            taken: Cell::new(0),
        }
    }

    fn approved(&self) -> impl Future<Output = Option<bool>> {
        let answer = match self.seen.get() {
            Stands::Gone => Some(false),
            Stands::Approved => Some(true),
            Stands::Waiting => {
                self.leader.set(Stands::Approved);
                self.seen.set(Stands::Approved);
                Some(true)
            }
        };
        std::future::ready(answer)
    }

    fn appears(&self) -> impl Future<Output = bool> {
        self.seen.set(self.leader.get());
        std::future::ready(self.seen.get() != Stands::Gone)
    }

    fn take(&self) -> impl Future<Output = Result<WaitingPairing, Status>> {
        self.taken.set(self.taken.get() + 1);
        let answer = if self.leader.get() == Stands::Approved {
            self.leader.set(Stands::Gone);
            Ok(WaitingPairing {
                id: "prg_p".to_owned(),
                approved: Some(ApprovedPairing::default()),
                ..Default::default()
            })
        } else {
            Err(Status::not_found("no such pairing waits"))
        };
        self.seen.set(self.leader.get());
        std::future::ready(answer)
    }

    async fn paired(&self) -> Result<WaitingPairing, Status> {
        taken_once_approved(
            &AtomicUsize::new(0),
            || self.approved(),
            || self.appears(),
            || self.take(),
        )
        .await
    }
}

fn same(answered: &Status, before: &Status) {
    assert_eq!(answered.code(), before.code());
    assert_eq!(answered.message(), before.message());
    assert_eq!(answered.details(), before.details());
}

#[tokio::test]
async fn a_pairing_approved_on_the_leader_that_this_node_has_not_seen_yet_is_taken() {
    let follower = Follower::new(Stands::Gone, Stands::Approved);
    let taken = follower.paired().await;
    assert_eq!(
        taken
            .map(|pairing| pairing.id)
            .map_err(|status| status.code()),
        Ok("prg_p".to_owned()),
        "the program is never told there is no pairing that the cluster has approved"
    );
    assert_eq!(follower.taken.get(), 1);
}

#[tokio::test]
async fn a_pairing_this_node_has_not_seen_and_that_waits_is_waited_for() {
    let follower = Follower::new(Stands::Gone, Stands::Waiting);
    let taken = follower.paired().await;
    assert_eq!(
        taken
            .map(|pairing| pairing.id)
            .map_err(|status| status.code()),
        Ok("prg_p".to_owned())
    );
    assert_eq!(follower.taken.get(), 1);
}

#[tokio::test]
async fn a_pairing_the_cluster_does_not_have_is_answered_as_before_and_nothing_is_proposed() {
    let follower = Follower::new(Stands::Gone, Stands::Gone);
    let refused = follower.paired().await.expect_err("there is none");
    same(&refused, &no_such_pairing());
    assert_eq!(
        follower.taken.get(),
        0,
        "a made-up pairing writes nothing to the agreed changes"
    );
}

#[tokio::test]
async fn a_pairing_that_has_lasted_its_time_is_answered_as_before() {
    let taken = Cell::new(0);
    let refused = taken_once_approved(
        &AtomicUsize::new(0),
        || std::future::ready(None),
        || std::future::ready(true),
        || {
            taken.set(taken.get() + 1);
            std::future::ready(Err(Status::internal("never asked")))
        },
    )
    .await
    .expect_err("it lasted its time");
    same(&refused, &no_such_pairing());
    assert_eq!(taken.get(), 0);
}

async fn junk(waiting: Arc<AtomicUsize>) -> Result<WaitingPairing, Status> {
    taken_once_approved(
        &waiting,
        || std::future::ready(Some(false)),
        std::future::pending::<bool>,
        || std::future::ready(Err(Status::internal("never asked"))),
    )
    .await
}

async fn settled(waiting: &AtomicUsize, at: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while waiting.load(Ordering::Acquire) != at {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the count settles");
}

#[tokio::test]
async fn made_up_pairings_beyond_the_most_waited_for_at_once_are_answered_at_once() {
    let waiting = Arc::new(AtomicUsize::new(0));
    let held: Vec<_> = (0..UNSEEN_AT_ONCE)
        .map(|_| tokio::spawn(junk(Arc::clone(&waiting))))
        .collect();
    settled(&waiting, UNSEEN_AT_ONCE).await;
    let beyond = tokio::time::timeout(Duration::from_secs(1), junk(Arc::clone(&waiting)))
        .await
        .expect("answered at once")
        .expect_err("there is none");
    same(&beyond, &no_such_pairing());
    assert_eq!(waiting.load(Ordering::Acquire), UNSEEN_AT_ONCE);
    for call in &held {
        call.abort();
    }
    for call in held {
        assert!(call.await.is_err_and(|ended| ended.is_cancelled()));
    }
    assert_eq!(
        waiting.load(Ordering::Acquire),
        0,
        "a call given up lets its wait go"
    );
}

#[tokio::test]
async fn a_wait_for_a_pairing_that_never_comes_is_let_go_when_it_ends() {
    let waiting = AtomicUsize::new(0);
    let refused = taken_once_approved(
        &waiting,
        || std::future::ready(Some(false)),
        || std::future::ready(false),
        || std::future::ready(Err(Status::internal("never asked"))),
    )
    .await
    .expect_err("there is none");
    same(&refused, &no_such_pairing());
    assert_eq!(waiting.load(Ordering::Acquire), 0);
}

fn too_many(refused: Result<impl Sized, Status>) {
    let Err(status) = refused else {
        panic!("not refused")
    };
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
    assert!(status.message().contains("too many"), "{status:?}");
}

/// A pairing is waited on by one call at a time: a second is refused as too
/// many waiting, and once the first is over another may wait.
#[test]
fn a_pairing_is_waited_on_by_one_call_at_a_time() {
    let waits = PairedWaits::new(4);
    let first = waits.hold("prg_a").expect("the first wait");
    too_many(waits.hold("prg_a"));
    drop(first);
    waits
        .hold("prg_a")
        .expect("another, once the first is over");
}

/// Calls without proof wait on no more pairings at once than may wait: one
/// more is refused as too many waiting.
#[test]
fn no_more_pairings_are_waited_on_than_may_wait() {
    let waits = PairedWaits::new(3);
    let held: Vec<_> = ["prg_a", "prg_b", "prg_c"]
        .into_iter()
        .map(|id| waits.hold(id).expect("a wait"))
        .collect();
    too_many(waits.hold("prg_d"));
    drop(held);
    waits.hold("prg_d").expect("one, once the others are over");
}

/// An approved pairing still answers its one waiter.
#[tokio::test]
async fn an_approved_pairing_answers_its_one_waiter() {
    let waits = PairedWaits::new(1);
    let _waiting = waits.hold("prg_p").expect("its one wait");
    let follower = Follower::new(Stands::Approved, Stands::Approved);
    let taken = follower.paired().await.expect("answered");
    assert_eq!(taken.id, "prg_p");
    too_many(waits.hold("prg_p"));
}
