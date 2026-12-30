//! A switch cut short: a machine this worker holds paused, which the cluster
//! still has here and moving to another worker, as a worker whose program
//! stopped between the switch's pause and its agreement leaves it. Its disks
//! may have been let go as they are and its packets sent to the other worker;
//! both are taken back before the machine runs on here.

use super::redirect::Toward;
use super::{Cluster, Hand, Processes};
use crate::cluster::Placement;
use crate::names::*;
use crate::state::{Change, Doing, Machine};

impl<C: Cluster, P: Processes> Hand<C, P> {
    /// Ends the vmm that holds `id` paused while the cluster has it stopped
    /// or hibernated: it is no run of the machine any more (as one a switch
    /// left, run elsewhere since), so it is ended with what was set up for
    /// it and never let run, and nothing of its disks is taken back from it.
    /// A disk the storage server here still holds let go is given up, so
    /// that the machine's next start or wake opens what the cluster has of
    /// it rather than what was let go here: known once the server has said
    /// what it holds. The GiveUp is ordered before any Warm of the start
    /// after, and a storage server takes one volume's orders in turn, so a
    /// give-up whose answer does not come in time still goes before it.
    pub(super) async fn end_outlived(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        // What the storage server here holds let go is known only once it
        // has said, on this conversation, what it holds: it tells its sizes
        // after that. Until then the vmm stays, and nothing is decided.
        self.until_heard(
            super::WARMING,
            "the storage server to say what it holds",
            |_| false,
            |heard| !heard.warms_wait(),
        )
        .await?;
        tracing::warn!(%id, phase = %wanted.phase, "a vmm holds the machine paused while the cluster has it {}: it is no run of the machine any more, and is ended, never let run; nothing of its disks is taken back from it", wanted.phase);
        self.give_up_machine(id, super::Leaving::Stays, super::VmmLog::Goes)
            .await?;
        let volumes: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        self.give_up_let_go(id, wanted, &volumes).await
    }

    /// Gives up each of `volumes` that the storage server here still holds
    /// let go for a switch, before a vmm is made for `id` here: what was let
    /// go here is another worker's to write, or was all in the pool when it
    /// was let go, so the machine's start or wake opens what the cluster has
    /// of it. Known once the server has said, on this conversation, what it
    /// holds. The GiveUp is ordered before the start's Warm, and a storage
    /// server takes one volume's orders in turn, so a give-up whose answer
    /// does not come in time still goes before it.
    ///
    /// Nothing is given up while the record still has the machine moving to
    /// another worker: a copy of its switch may still be agreed, and the
    /// other worker would then go on from where the disk was let go, past
    /// whatever a run here wrote. The start waits until the move is called
    /// off, as a released disk's writes would.
    pub(super) async fn give_up_let_go(
        &self,
        id: &MachineId,
        wanted: &Machine,
        volumes: &[VolumeName],
    ) -> anyhow::Result<()> {
        self.until_heard(
            super::WARMING,
            "the storage server to say what it holds",
            |_| false,
            |heard| !heard.warms_wait(),
        )
        .await?;
        let released: Vec<VolumeName> = self.parts.link.heard.read(|heard| {
            volumes
                .iter()
                .filter(|volume| heard.released.contains_key(*volume))
                .cloned()
                .collect()
        });
        if released.is_empty() {
            return Ok(());
        }
        let node = self.node();
        if let Some(to) = wanted.moving.as_ref().filter(|to| **to != node) {
            self.call_off_cut_move(id, to).await?;
        }
        self.give_up_disks(&released).await?;
        tracing::info!(%id, disks = released.len(), "the disks the storage server here held let go are given up before the machine is started here: it opens what the cluster has of them");
        Ok(())
    }

    /// Settles the move to `to` of `id`, which has no vmm here and whose disks
    /// are let go here for that move, by having the cluster agree that the
    /// move is called off, as a switch cut short with its vmm still here is
    /// ([`Self::undo_half_switch`]). Exactly one of the two is in its log
    /// first: a switch already agreed leaves the machine on `to`, and nothing
    /// here is given up or started; a call-off agreed first refuses every
    /// copy of the switch after it. Ok only once the cluster has the machine
    /// here, moving nowhere.
    async fn call_off_cut_move(&self, id: &MachineId, to: &NodeName) -> anyhow::Result<()> {
        let (stayed, placement) = self
            .parts
            .cluster
            .decide_placing(
                Change::Stayed {
                    machine: id.clone(),
                    why: format!(
                        "its move to {to} was cut short when its worker {} restarted: it is called off, and the machine starts again on {}",
                        self.node(),
                        self.node()
                    ),
                    doing: Doing::Move,
                    point: None,
                },
                id,
            )
            .await;
        if let Err(refused) = &stayed {
            tracing::info!(%id, %to, "the cluster did not take the move's call-off: {refused}; where it has the machine now decides");
        }
        let node = self.node();
        match placement {
            Some(Placement::On { on, moving })
                if on.as_ref() == Some(&node)
                    && moving.as_ref().is_none_or(|moving| *moving == node) =>
            {
                tracing::info!(%id, %to, "a move cut short with no vmm of it left here is called off: the machine starts here");
                // The worker it was going to forgets what came of it at once,
                // not at its next pass.
                if let Some(mut peer) = self.parts.cluster.peer(to) {
                    let (id, to, from) = (id.clone(), to.clone(), node.clone());
                    tokio::spawn(async move {
                        let forgotten = peer
                            .forget(crate::proto::ForgetRequest {
                                machine: id.0.clone(),
                                from: from.0,
                                ..Default::default()
                            })
                            .await;
                        if let Err(status) = forgotten {
                            tracing::warn!(%id, %to, "the worker its move was going to did not forget it: {}", status.message());
                        }
                    });
                }
                Ok(())
            }
            Some(Placement::On { on: Some(on), .. }) if on != node => anyhow::bail!(
                "its move to {to} was agreed before it could be called off: it is on {on} now, and it is not started here"
            ),
            Some(Placement::On { on: Some(_), .. }) => anyhow::bail!(
                "its disks are let go here for its move to {to}, which the cluster has not called off yet: it starts here once it has"
            ),
            Some(Placement::On { on: None, .. }) => {
                anyhow::bail!("the cluster has it on no worker now: it is not started here")
            }
            Some(Placement::Gone) => {
                anyhow::bail!("the cluster no longer has it: it is not started here")
            }
            None => anyhow::bail!(
                "its disks are let go here for its move to {to}, and this worker does not know yet whether the cluster called the move off: it starts here once it has"
            ),
        }
    }

    /// Whether `id`, paused here, is the machine of a switch cut short: the
    /// storage server says one of its disks is let go as it is, or it is
    /// wanted running and the cluster has it moving elsewhere. A machine
    /// wanted paused that moves is paused by its owner, not by a switch, and
    /// moves as any machine does.
    pub(super) fn half_switched(&self, id: &MachineId, wanted: &Machine) -> bool {
        let _ = id;
        let node = self.node();
        let moving_away = wanted.moving.as_ref().is_some_and(|to| *to != node);
        let released = self.parts.link.heard.read(|heard| {
            wanted
                .disks
                .iter()
                .any(|disk| heard.released.contains_key(&disk.volume))
        });
        released || (moving_away && wanted.wanted == crate::state::Phase::Running)
    }

    /// Undoes what a switch cut short left: first settles in the cluster
    /// whether the switch was agreed, by having it agree that the move is
    /// called off; then exactly one of the two is in its log first. A switch
    /// the stopped program had already handed to the leader is either before
    /// it, and the machine is on another worker now: the still copy, nothing
    /// is undone, false; or after it, and is refused, since the machine moves
    /// nowhere any more. Then every disk of the machine is taken back as it
    /// was let go (a Release still under way included; a disk never let go
    /// is unchanged), each net's packets come here again, and the other
    /// worker is told to forget it: true, and it may run on here.
    pub(super) async fn undo_half_switch(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<bool> {
        // Brought back by the cluster: its switch is settled, and a move asked
        // since is a move of its own, which nothing of this one calls off.
        // The mark is cleared whenever the machine stops being a copy paused
        // here (a stop, its giving up, a new move begun), so a move it marks
        // has not begun its switch; and only a machine the record has on
        // this worker is taken back by it: one the record has elsewhere is
        // the still copy of a later switch, and goes the way below.
        if super::lock(&self.shared.brought_back).remove(id) {
            let node = self.node();
            let here = self
                .parts
                .cluster
                .placed_where(id)
                .is_some_and(|(on, _)| on.as_ref() == Some(&node));
            if here {
                self.take_back(id, wanted).await?;
                tracing::info!(%id, "a machine brought back is taken back: its disks and packets are here again, and a move asked since goes on");
                return Ok(true);
            }
            tracing::info!(%id, "a machine marked brought back is not on this worker in the record: the mark is stale, and its switch is settled as any cut short");
        }
        let (stayed, placement) = self
            .parts
            .cluster
            .decide_placing(
                Change::Stayed {
                    machine: id.clone(),
                    why: String::from("a move of it was cut short: it is taken back here"),
                    doing: Doing::Move,
                    point: None,
                },
                id,
            )
            .await;
        if let Err(refused) = &stayed {
            tracing::info!(%id, "the cluster did not take the move's call-off: {refused}; where it has the machine now decides");
        }
        let node = self.node();
        let Some(placement) = placement else {
            anyhow::bail!(
                "this worker cannot follow the cluster and was not told where the cluster has it: nothing is taken back"
            );
        };
        let (on, moving) = match placement {
            Placement::On { on, moving } => (on, moving.filter(|to| *to != node)),
            Placement::Gone => (None, None),
        };
        if on.as_ref() == Some(&node)
            && let Some(to) = moving
        {
            anyhow::bail!(
                "the cluster still has it moving to {to}: its move's call-off is not agreed yet, so nothing is taken back"
            );
        }
        if on.as_ref() != Some(&node) {
            tracing::info!(%id, on = ?on, "a machine paused here whose switch was cut short is on another worker now: it is the still copy, and nothing is taken back");
            return Ok(false);
        }
        let disks = self.take_back(id, wanted).await?;
        if let Some(to) = wanted.moving.clone().filter(|to| *to != node)
            && let Some(mut peer) = self.parts.cluster.peer(&to)
        {
            let (id, from) = (id.clone(), node.clone());
            tokio::spawn(async move {
                let forgotten = peer
                    .forget(crate::proto::ForgetRequest {
                        machine: id.0.clone(),
                        from: from.0,
                        ..Default::default()
                    })
                    .await;
                if let Err(status) = forgotten {
                    tracing::warn!(%id, %to, "the worker its move was going to did not forget it: {}", status.message());
                }
            });
        }
        crate::waiting::over(id, crate::waiting::Source::Moved);
        tracing::info!(%id, disks = disks.len(), "a switch cut short is undone: its disks are taken back and its packets come here; it runs on here");
        Ok(true)
    }

    /// Takes the machine's disks back as they were let go and has its nets'
    /// packets come here again: what it had before its switch. Answers the
    /// disks.
    async fn take_back(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<Vec<VolumeName>> {
        let disks: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        if !disks.is_empty() {
            self.resume_disks(&disks).await?;
        }
        for (tap, address, scope) in self.nets_of(id, wanted) {
            if let Err(error) = self.point(id, scope, address, &Toward::Tap(tap)) {
                tracing::warn!(%id, %address, "the net's packets do not come here again: {error:#}");
            }
        }
        Ok(disks)
    }
}
