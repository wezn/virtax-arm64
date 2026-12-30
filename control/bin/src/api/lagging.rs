use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message;
use tonic::Status;
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto::{self, change};
use virtax_cluster::state::State;

use super::Agrees;
use crate::failure;

/// A follower whose copy of the state is `seen`, behind the leader's: the
/// leader applies every change proposed to its own, and the follower has
/// reached it once the change is answered.
pub struct Lagging {
    pub seen: Mutex<State>,
    pub leader: Mutex<State>,
    /// What others get agreed just before each change proposed here.
    pub crossing: Mutex<Crossing>,
    /// How many times this node was asked to catch up with the leader.
    pub caught_up: AtomicUsize,
}

pub type Crossing = Box<dyn FnMut(&mut State) + Send>;

impl Lagging {
    pub fn new(seen: impl Into<State>, leader: impl Into<State>) -> Self {
        Self {
            seen: Mutex::new(seen.into()),
            leader: Mutex::new(leader.into()),
            crossing: Mutex::new(Box::new(|_| {})),
            caught_up: AtomicUsize::new(0),
        }
    }

    /// A node that is not behind.
    pub fn level(state: impl Into<State>) -> Self {
        let state = state.into();
        Self::new(state.clone(), state)
    }
}

impl Agrees for Lagging {
    fn state(&self) -> Arc<State> {
        Arc::new(self.seen.lock().expect("seen").clone())
    }

    fn caught_up(&self) -> impl Future<Output = Result<(), Status>> + Send {
        self.caught_up.fetch_add(1, Ordering::Relaxed);
        *self.seen.lock().expect("seen") = self.leader.lock().expect("leader").clone();
        async { Ok(()) }
    }

    fn propose<A: Message + Default + Send>(
        &self,
        change: change::Change,
    ) -> impl Future<Output = Result<A, Status>> + Send {
        let mut leader = self.leader.lock().expect("leader");
        (self.crossing.lock().expect("crossing"))(&mut leader);
        let outcome = apply_to(
            &mut leader,
            proto::Change {
                change: Some(change),
            },
        );
        *self.seen.lock().expect("seen") = leader.clone();
        let answer = match outcome {
            Outcome::Done(answer) => answer
                .decode::<A>()
                .map_err(|error| Status::internal(error.to_string())),
            Outcome::Refused(refusal) => Err(failure::of_refusal(refusal)),
        };
        async move {
            tokio::task::yield_now().await;
            answer
        }
    }
}
