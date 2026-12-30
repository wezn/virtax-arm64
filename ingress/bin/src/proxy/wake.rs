use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use virtax_machine::{MachineId, Phase};

use super::machine::{self, Unreachable};
use crate::state::{Host, HostId, HostTarget, Learned, View};

/// How long, at most, the connections for a host whose machine the cluster
/// wakes are held, however long the wake goes on.
pub const WAKING: Duration = Duration::from_secs(120);

/// How long a wake the cluster took is waited for to show in this node's
/// view (the machine wanted running) before it counts as given up.
pub const TAKEN: Duration = Duration::from_secs(5);

/// How many connections are held for one host at once; one more is answered
/// as for a machine that does not answer, at once.
pub const MOST_HELD: usize = 256;

pub type Asked = Pin<Box<dyn Future<Output = Result<(), NotTaken>> + Send>>;

/// Why the cluster did not take a wake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotTaken {
    /// It said no: the machine is left as it is.
    Refused(String),
    /// No control node answered: the wake may have been taken all the same,
    /// and is waited for as one taken.
    Unanswered(String),
}

/// How this node asks the cluster to wake a hibernated machine for a host.
pub trait Asker: Send + Sync + 'static {
    fn wake(&self, machine: &MachineId, host: &HostId) -> Asked;
}

/// Where a wake this node asked for is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wake {
    /// Asked, and the cluster has not answered yet.
    Asking,
    /// The cluster took it, at this instant; this node's view has not shown
    /// the machine wanted running yet.
    Taken(Instant),
    /// The machine is wanted running and does not run yet.
    Waking,
    /// It runs, or the wake is given up, refused or past [`WAKING`]: the
    /// connections held for it go on or are answered now.
    Over,
}

/// The machines this node has asked the cluster to wake, each with where its
/// wake is: one ask for every connection that arrives while it wakes, and a
/// new one for a connection once that wake is over.
#[derive(Clone)]
pub struct Wakes {
    asker: Arc<dyn Asker>,
    asked: Arc<Mutex<HashMap<MachineId, watch::Receiver<Wake>>>>,
    held: Arc<Mutex<HashMap<HostId, usize>>>,
}

/// One connection held for a host, counted until it goes.
struct Held {
    held: Arc<Mutex<HashMap<HostId, usize>>>,
    host: HostId,
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut held = self
            .held
            .lock()
            .expect("the held connections are not poisoned");
        if let Some(count) = held.get_mut(&self.host) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                held.remove(&self.host);
            }
        }
    }
}

impl Wakes {
    pub fn new(asker: Arc<dyn Asker>) -> Self {
        Self {
            asker,
            asked: Arc::default(),
            held: Arc::default(),
        }
    }

    /// Where the host's machine is reached. For a host that wakes, a
    /// hibernated machine is woken and the caller held for as long as the
    /// cluster wakes it, [`WAKING`] at most, and answered at once when the
    /// wake is over without the machine running; at most [`MOST_HELD`] are
    /// held for one host. Anything else is answered as this node's view has
    /// it now.
    pub async fn reach(&self, learned: &Learned, host: &Host) -> Result<SocketAddr, Unreachable> {
        let first = machine::reach(&learned.borrow(), host.to.as_ref());
        let to = match (&first, &host.to) {
            (
                Err(Unreachable::NotRunning {
                    phase: Phase::Hibernated,
                    ..
                }),
                Some(to),
            ) if host.wakes => to,
            _ => return first,
        };
        let Some(_held) = self.hold(&host.id) else {
            tracing::info!(machine = %to.machine, host = %host.id, most = MOST_HELD, "as many connections as are held for a host are held already: this one is answered at once");
            return first;
        };
        let mut wake = self.ask(learned, to, &host.id);
        let mut learned = learned.clone();
        let started = Instant::now();
        let until = started + WAKING;
        loop {
            let reached = machine::reach(&learned.borrow_and_update(), Some(to));
            if let Ok(at) = reached {
                tracing::info!(machine = %to.machine, host = %host.id, waited_ms = started.elapsed().as_millis(), "a woken machine runs: its held connection goes on");
                return Ok(at);
            }
            if *wake.borrow_and_update() == Wake::Over {
                tracing::info!(machine = %to.machine, host = %host.id, waited_ms = started.elapsed().as_millis(), "the machine's wake is over and it does not run: its held connection is answered");
                return first;
            }
            tokio::select! {
                changed = learned.changed() => if changed.is_err() {
                    return first;
                },
                changed = wake.changed() => if changed.is_err() {
                    return first;
                },
                () = tokio::time::sleep_until(until) => {
                    tracing::info!(machine = %to.machine, host = %host.id, "the machine did not run within the time a woken machine is waited for");
                    return first;
                }
            }
        }
    }

    fn hold(&self, host: &HostId) -> Option<Held> {
        let mut held = self
            .held
            .lock()
            .expect("the held connections are not poisoned");
        let count = held.entry(host.clone()).or_default();
        if *count >= MOST_HELD {
            return None;
        }
        *count += 1;
        Some(Held {
            held: Arc::clone(&self.held),
            host: host.clone(),
        })
    }

    /// The wake of `to`'s machine: the one asked already, if it is not over,
    /// or a new one.
    fn ask(&self, learned: &Learned, to: &HostTarget, host: &HostId) -> watch::Receiver<Wake> {
        let machine = &to.machine;
        let (tell, wake) = {
            let mut asked = self.asked.lock().expect("the asked wakes are not poisoned");
            if let Some(wake) = asked.get(machine)
                && *wake.borrow() != Wake::Over
            {
                return wake.clone();
            }
            let (tell, wake) = watch::channel(Wake::Asking);
            asked.insert(machine.clone(), wake.clone());
            (tell, wake)
        };
        tracing::info!(%machine, %host, "a connection for a hibernated machine's host wakes it");
        let asking = self.asker.wake(machine, host);
        let (asked, mut learned, to) = (Arc::clone(&self.asked), learned.clone(), to.clone());
        let mine = wake.clone();
        tokio::spawn(async move {
            let machine = &to.machine;
            let until = Instant::now() + WAKING;
            match asking.await {
                Ok(()) => {
                    tell.send_replace(Wake::Taken(Instant::now()));
                }
                Err(NotTaken::Unanswered(why)) => {
                    tracing::warn!(%machine, %why, "no control node answered the wake: it is waited for as one taken");
                    tell.send_replace(Wake::Taken(Instant::now()));
                }
                Err(NotTaken::Refused(why)) => {
                    tracing::warn!(%machine, %why, "the cluster did not take the wake");
                    tell.send_replace(Wake::Over);
                }
            }
            while *tell.borrow() != Wake::Over {
                let now = *tell.borrow();
                let next = woken(&learned.borrow_and_update(), &to, now);
                if next != now {
                    tell.send_replace(next);
                    continue;
                }
                let taken_until = match now {
                    Wake::Taken(at) => at + TAKEN,
                    Wake::Asking | Wake::Waking | Wake::Over => until,
                };
                tokio::select! {
                    changed = learned.changed() => if changed.is_err() {
                        tell.send_replace(Wake::Over);
                    },
                    () = tokio::time::sleep_until(taken_until.min(until)) => {
                        if Instant::now() >= until {
                            tell.send_replace(Wake::Over);
                        } else if let Wake::Taken(_) = now {
                            tracing::info!(%machine, "the cluster took the wake, but the machine was not wanted running in time: it is given up");
                            tell.send_replace(Wake::Over);
                        }
                    }
                }
            }
            let mut asked = asked.lock().expect("the asked wakes are not poisoned");
            if asked
                .get(machine)
                .is_some_and(|wake| wake.same_channel(&mine))
            {
                asked.remove(machine);
            }
        });
        wake
    }
}

/// Where a wake taken by the cluster is now, by this node's view: over once
/// the machine runs, once it is gone from the view, or once it is no longer
/// wanted running. What its worker says of it meanwhile (its waiting words:
/// its memory being brought, a start tried again) is no sign either way, so
/// a wake that the worker fails while the machine stays wanted running holds
/// its connections to [`WAKING`].
fn woken(view: &View, to: &HostTarget, now: Wake) -> Wake {
    if machine::reach(view, Some(to)).is_ok() {
        return Wake::Over;
    }
    let Some(found) = view.machine(&to.machine) else {
        return Wake::Over;
    };
    let wanted_running = found.wanted == Some(Phase::Running);
    match now {
        Wake::Asking | Wake::Over => now,
        Wake::Taken(_) if wanted_running => Wake::Waking,
        Wake::Taken(_) => now,
        Wake::Waking if wanted_running => Wake::Waking,
        // Given up, or hibernated or stopped again before it ran.
        Wake::Waking => Wake::Over,
    }
}

#[cfg(test)]
mod tests;
