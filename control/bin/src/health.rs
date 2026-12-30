use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use virtax_cluster::proto::{Found, FoundHealth, Health, Member, change::Change, learner};
use virtax_cluster::state::Members;

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(1);

/// The longest the leader's checks may go between two of theirs and still be
/// said to have run: a longer wait is time they did not run (the host stood
/// still or slept), and a node's silence over it is not counted.
const STILL: Duration = Duration::from_secs(3);

/// Since when the leader's own checks have run without standing still: a
/// node's silence counts only from then, as after a change of leader.
#[derive(Debug, Default)]
struct Judging {
    since: Option<Instant>,
    /// When the last check ended.
    ended: Option<Instant>,
}

impl Judging {
    /// A check begins at `now`: the time silence counts from.
    fn begins(&mut self, now: Instant) -> Instant {
        let stood_still = self
            .ended
            .is_some_and(|ended| now.saturating_duration_since(ended) > STILL);
        match self.since {
            Some(since) if !stood_still => since,
            _ => *self.since.insert(now),
        }
    }

    /// The check ended at `now`.
    fn ended(&mut self, now: Instant) {
        self.ended = Some(now);
    }
}

fn name(member: &Member) -> Option<&str> {
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Ingress(ingress) => Some(&ingress.name),
        learner::Kind::Worker(worker) => Some(&worker.name),
    }
}

/// What the leader finds of a node at `now`: dead once it has heard nothing
/// from it for longer than `allowed`, counting from when it began to lead at
/// the earliest (`since`), so that a change of leader alone finds no node dead.
fn found(last: Option<Instant>, since: Instant, allowed: Duration, now: Instant) -> Found {
    let last = last.unwrap_or(since).max(since);
    if now.saturating_duration_since(last) > allowed {
        Found::Dead
    } else {
        Found::Alive
    }
}

pub async fn check(api: Api, stop: CancellationToken) {
    let allowed = Duration::from_secs(api.cluster.common().dead_after.0);
    let mut judging = Judging::default();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        if !api.cluster.is_leader() {
            judging = Judging::default();
            continue;
        }
        let since = judging.begins(Instant::now());
        let seen = api
            .cluster
            .seen()
            .lock()
            .map(|seen| seen.clone())
            .unwrap_or_default();
        for member in api.state().table::<Members>().in_order() {
            let Some(node) = name(member) else { continue };
            let found = found(seen.get(node).copied(), since, allowed, Instant::now());
            let now = match member.health() {
                Health::Alive => Found::Alive,
                Health::Dead => Found::Dead,
            };
            if found == now {
                continue;
            }
            let change = Change::Health(FoundHealth {
                node: node.to_owned(),
                found: found as i32,
            });
            if let Err(status) = api.propose::<Member>(change).await {
                tracing::warn!(%status, node, "the health check could not record what it found");
            }
        }
        // From the end of what it did, so that a check that waited on its own
        // proposals is not taken for one that stood still.
        judging.ended(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue 2416: the leader's host stands still for 60 s between two of
    /// its checks, the worker last heard just before. At the check after the
    /// gap it is alive; dead only once the time allowed passes from then
    /// with nothing heard.
    #[test]
    fn a_leader_that_stood_still_counts_no_nodes_silence_over_it() {
        let allowed = Duration::from_secs(30);
        let begun = Instant::now();
        let mut judging = Judging::default();
        let heard = Some(begun);
        let since = judging.begins(begun + EVERY);
        assert_eq!(found(heard, since, allowed, begun + EVERY), Found::Alive);
        judging.ended(begun + EVERY);
        let woken = begun + EVERY + Duration::from_secs(60);
        let since = judging.begins(woken);
        assert_eq!(since, woken, "silence counts from the check after the gap");
        assert_eq!(found(heard, since, allowed, woken), Found::Alive);
        let mut at = woken;
        while at < woken + allowed {
            judging.ended(at);
            at += EVERY;
            let since = judging.begins(at);
            assert_eq!(
                since, woken,
                "checks a second apart stand still for none of it"
            );
            let expected = if at.saturating_duration_since(woken) > allowed {
                Found::Dead
            } else {
                Found::Alive
            };
            assert_eq!(found(heard, since, allowed, at), expected);
        }
        judging.ended(at);
        let late = at + EVERY;
        assert_eq!(
            found(heard, judging.begins(late), allowed, late),
            Found::Dead,
            "dead once the time allowed passed with nothing heard"
        );
    }

    /// A check that waits on its proposals for longer than STILL is not one
    /// that stood still: the time is measured from its end.
    #[test]
    fn a_check_that_waited_on_its_proposals_did_not_stand_still() {
        let begun = Instant::now();
        let mut judging = Judging::default();
        let since = judging.begins(begun);
        judging.ended(begun + Duration::from_secs(10));
        assert_eq!(judging.begins(begun + Duration::from_secs(11)), since);
    }

    #[test]
    fn a_new_leader_finds_no_node_dead_before_it_has_led_for_the_time_allowed() {
        let allowed = Duration::from_secs(30);
        let since = Instant::now();
        let before = since.checked_sub(Duration::from_secs(600)).unwrap();
        let soon = since + allowed - Duration::from_secs(1);
        let late = since + allowed + Duration::from_secs(1);
        assert_eq!(found(None, since, allowed, soon), Found::Alive);
        assert_eq!(
            found(Some(before), since, allowed, soon),
            Found::Alive,
            "what it heard before it led counts from when it began to lead"
        );
        assert_eq!(found(None, since, allowed, late), Found::Dead);
        assert_eq!(found(Some(before), since, allowed, late), Found::Dead);
        assert_eq!(
            found(Some(since + Duration::from_secs(20)), since, allowed, late),
            Found::Alive
        );
    }
}
