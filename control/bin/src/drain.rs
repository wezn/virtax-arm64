use std::time::Duration;

use tokio_util::sync::CancellationToken;
use virtax_cluster::proto::{Member, Membership, MoveMachine, Placed, change::Change, learner};
use virtax_cluster::state::{MemberByMembership, Members, State};
use virtax_machine::proto::Phase;

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(5);
pub const AT_A_TIME: usize = 2;

fn draining_worker(member: &Member) -> Option<&str> {
    if member.membership() != Membership::Draining {
        return None;
    }
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Worker(worker) => Some(worker.name.as_str()),
        learner::Kind::Ingress(_) => None,
    }
}

fn settled(machine: &Placed) -> bool {
    machine.phase == machine.wanted
        && matches!(
            Phase::try_from(machine.phase),
            Ok(Phase::Running | Phase::Paused)
        )
}

fn under_way(machine: &Placed, worker: &str) -> bool {
    settled(machine) && machine.moving.as_deref().is_some_and(|to| to != worker)
}

struct Draining<'a> {
    worker: &'a str,
    room: usize,
    movable: Vec<&'a str>,
}

fn draining(state: &State) -> Vec<Draining<'_>> {
    let draining = Membership::Draining;
    state
        .in_taken_order::<Members>(
            state
                .table::<Members>()
                .by_in_order::<MemberByMembership>(draining..=draining),
        )
        .into_iter()
        .filter_map(draining_worker)
        .map(|worker| {
            let on = || {
                state
                    .in_taken_order::<virtax_cluster::state::Machines>(
                        state
                            .table::<virtax_cluster::state::Machines>()
                            .by_in_order::<virtax_cluster::state::MachineOn>(
                            String::from(worker)..=String::from(worker),
                        ),
                    )
                    .into_iter()
            };
            let moving = on().filter(|machine| under_way(machine, worker)).count();
            Draining {
                worker,
                room: AT_A_TIME.saturating_sub(moving),
                movable: on()
                    .filter(|machine| settled(machine) && machine.moving.is_none())
                    .map(|machine| machine.id.as_str())
                    .collect(),
            }
        })
        .collect()
}

async fn moved<F, Moving>(state: &virtax_cluster::state::State, mut move_one: F) -> Vec<String>
where
    F: FnMut(String, String) -> Moving,
    Moving: Future<Output = bool>,
{
    let mut moved = Vec::new();
    for worker in draining(state) {
        let mut room = worker.room;
        for machine in worker.movable {
            if room == 0 {
                break;
            }
            if move_one(machine.to_owned(), worker.worker.to_owned()).await {
                room -= 1;
                moved.push(machine.to_owned());
            }
        }
    }
    moved
}

pub async fn drain(api: Api, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        if !api.cluster.is_leader() {
            continue;
        }
        let state = api.state();
        moved(&state, |machine, from| {
            let api = api.clone();
            async move {
                use tracing::Instrument;
                let span = tracing::info_span!(
                    parent: None,
                    "virtax.node.drain",
                    otel.name = virtax_program::telemetry::metrics::spans::NODE_DRAIN,
                    "virtax.node.name" = %from,
                    "virtax.machine.id" = %machine,
                );
                match api
                    .propose::<Placed>(Change::MoveMachine(MoveMachine {
                        machine: machine.clone(),
                        to: String::new(),
                        held_still_at_most: None,
                        draining: from.clone(),
                    }))
                    .instrument(span)
                    .await
                {
                    Ok(placed) => match placed.moving {
                        Some(to) => {
                            tracing::info!(
                                machine,
                                from,
                                to,
                                "moving a machine off a draining worker"
                            );
                            true
                        }
                        None => {
                            tracing::info!(
                                machine,
                                from,
                                why = placed.waiting.unwrap_or_default(),
                                "a draining worker's machine stays for now"
                            );
                            false
                        }
                    },
                    Err(status) => {
                        tracing::info!(
                            machine,
                            from,
                            why = status.message(),
                            "a draining worker's machine stays for now"
                        );
                        false
                    }
                }
            }
        })
        .await;
    }
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;
