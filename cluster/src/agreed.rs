//! The changes this node applies, told to everyone who follows them. A change
//! is held until every follower has heard it, and the newest are held for a
//! follower that reads slower than they come up to a number of changes and a
//! number of bytes; a follower that falls further behind hears how many it
//! missed, and reads the state again.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use prost::Message;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::sync::watch;

use crate::sizes::LARGEST_CHANGE;
use crate::{Agreed, Position};

/// The most changes held for followers.
pub(crate) const MOST_CHANGES: usize = 4096;

/// The most bytes of changes held for followers, as the changes are written
/// out: sixteen of the largest change the cluster agrees to.
pub(crate) const MOST_BYTES: usize = 16 * LARGEST_CHANGE;

struct Held {
    /// The number of the oldest change held; each change told takes the next.
    first: u64,
    changes: VecDeque<(Arc<Agreed>, usize)>,
    bytes: usize,
    /// How many followers hear each number next.
    following: BTreeMap<u64, usize>,
    /// Whether the node is gone: set under the same lock as every change
    /// told, so a follower that finds it set has every change told before.
    closed: bool,
}

impl Held {
    fn told(&self) -> u64 {
        self.first + self.changes.len() as u64
    }

    fn follow(&mut self, next: u64) {
        *self.following.entry(next).or_default() += 1;
    }

    fn unfollow(&mut self, next: u64) {
        if let Some(count) = self.following.get_mut(&next) {
            *count -= 1;
            if *count == 0 {
                self.following.remove(&next);
            }
        }
    }

    fn moved(&mut self, from: u64, to: u64) {
        self.unfollow(from);
        self.follow(to);
        self.let_go();
    }

    /// Lets go of every change all followers heard, and of the oldest while
    /// more than [`MOST_CHANGES`] or [`MOST_BYTES`] are held, but never of the
    /// newest one a follower has yet to hear.
    fn let_go(&mut self) {
        let heard = self
            .following
            .keys()
            .next()
            .copied()
            .unwrap_or_else(|| self.told());
        while let Some((_, bytes)) = self.changes.front() {
            let over = self.changes.len() > MOST_CHANGES || self.bytes > MOST_BYTES;
            if !(self.first < heard || (over && self.changes.len() > 1)) {
                return;
            }
            self.bytes -= *bytes;
            self.changes.pop_front();
            self.first += 1;
        }
    }
}

/// Tells the changes this node applies.
pub struct Sender {
    held: Arc<Mutex<Held>>,
    told: watch::Sender<u64>,
    /// How far in the record every change applied is told, whatever kind of
    /// entry ends there: an entry that is no change (an election's, or a
    /// membership's) moves it on with none told for it.
    through: watch::Sender<Position>,
}

/// The node is gone: said under the lock, after every change it told, and
/// before the followers' waits are woken (the watch goes after this).
impl Drop for Sender {
    fn drop(&mut self) {
        if let Ok(mut held) = self.held.lock() {
            held.closed = true;
        }
    }
}

impl Default for Sender {
    fn default() -> Self {
        Self::new()
    }
}

impl Sender {
    pub fn new() -> Self {
        Self {
            held: Arc::new(Mutex::new(Held {
                first: 0,
                changes: VecDeque::new(),
                bytes: 0,
                following: BTreeMap::new(),
                closed: false,
            })),
            told: watch::Sender::new(0),
            through: watch::Sender::new(Position(0)),
        }
    }

    /// Says every change applied up to `at` is told; never moves back.
    pub fn reached(&self, at: Position) {
        self.through.send_if_modified(|through| {
            let further = at > *through;
            if further {
                *through = at;
            }
            further
        });
    }

    /// Follows how far in the record every change applied is told.
    pub fn through(&self) -> watch::Receiver<Position> {
        self.through.subscribe()
    }

    /// Tells `agreed` to every follower; with none, nothing is held.
    pub fn send(&self, agreed: Agreed) {
        let bytes = agreed.change.encoded_len();
        let told = {
            let mut held = self.held.lock().expect("the held changes are not poisoned");
            held.changes.push_back((Arc::new(agreed), bytes));
            held.bytes += bytes;
            held.let_go();
            held.told()
        };
        self.told.send_replace(told);
    }

    /// Follows the changes told from now on.
    pub fn subscribe(&self) -> Receiver {
        let next = {
            let mut held = self.held.lock().expect("the held changes are not poisoned");
            let next = held.told();
            held.follow(next);
            next
        };
        Receiver {
            held: Arc::clone(&self.held),
            told: self.told.subscribe(),
            next,
        }
    }

    /// How many changes and how many bytes of them are held.
    #[cfg(test)]
    pub(crate) fn holding(&self) -> (usize, usize) {
        let held = self.held.lock().expect("the held changes are not poisoned");
        (held.changes.len(), held.bytes)
    }
}

/// One follower of the agreed changes, which hears each in the order they
/// were told.
pub struct Receiver {
    held: Arc<Mutex<Held>>,
    told: watch::Receiver<u64>,
    next: u64,
}

impl Receiver {
    /// The next change told, if it is here: `Lagged` with how many were let
    /// go before this follower heard them, after which it hears the oldest
    /// still held; `Closed` once the node is gone and every change is heard.
    pub fn try_recv(&mut self) -> Result<Agreed, TryRecvError> {
        let heard = {
            let mut held = self.held.lock().expect("the held changes are not poisoned");
            if self.next < held.first {
                let (missed, first) = (held.first - self.next, held.first);
                held.moved(self.next, first);
                self.next = first;
                return Err(TryRecvError::Lagged(missed));
            }
            let at = usize::try_from(self.next - held.first).unwrap_or(usize::MAX);
            let heard = held.changes.get(at).map(|(agreed, _)| Arc::clone(agreed));
            if heard.is_some() {
                held.moved(self.next, self.next + 1);
                self.next += 1;
            }
            // Read under the lock with the changes: closed only once every
            // change told before the node went is heard.
            heard.ok_or(match held.closed {
                true => TryRecvError::Closed,
                false => TryRecvError::Empty,
            })
        };
        heard.map(Arc::unwrap_or_clone)
    }

    /// Waits for the next change told, as [`Self::try_recv`] says.
    pub async fn recv(&mut self) -> Result<Agreed, RecvError> {
        loop {
            self.told.borrow_and_update();
            match self.try_recv() {
                Ok(agreed) => return Ok(agreed),
                Err(TryRecvError::Lagged(missed)) => return Err(RecvError::Lagged(missed)),
                Err(TryRecvError::Closed) => return Err(RecvError::Closed),
                Err(TryRecvError::Empty) => {
                    let _ = self.told.changed().await;
                }
            }
        }
    }
}

impl Drop for Receiver {
    /// Never panics, as a drop may come while a panic unwinds: with the held
    /// changes poisoned it lets go of nothing, and every other use of them
    /// fails on its own.
    fn drop(&mut self) {
        let Ok(mut held) = self.held.lock() else {
            return;
        };
        held.unfollow(self.next);
        held.let_go();
    }
}

#[cfg(test)]
mod tests;
