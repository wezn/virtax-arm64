//! Regions made here for a coming machine's pages that could not be removed
//! when its attempt was let go, as a chunk was still being written into them:
//! kept in a file beside what the worker holds, so that a worker started again
//! still knows them, and removed as soon as nothing maps them any more, by
//! whichever path the machine comes back, or never comes back, here.
//!
//! The layers of memory under such a region, and under any region made for a
//! machine that did not come to run here, are given up with it, except while
//! the machine is still this worker's to run without having run here yet
//! (placed here, on its way here or expected here): the worker it comes from
//! may send it again over those layers. Those are kept in the same file under
//! the machine's name, with why, and given up as soon as the machine runs here
//! (its own regions then hold them), or is placed elsewhere, stops or is gone.
//! Nothing is given up while this worker does not follow the cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::bail;
use serde::{Deserialize, Serialize};

use super::{Cluster, HeldRegion, Processes, Shared, durable, lock};
use crate::memory::Outcome;
use crate::names::{MachineId, MemoryLayerName, RegionName};

/// One region left over, the layer of its own that holds its pages, the
/// layers it lies on, and the attempt of the move it was made for: none in a
/// file of a build before, which kept no layers under it either. Once the
/// region is removed while its machine is still this worker's to run, it is
/// kept with why (`kept`): the region and its own layer are gone from the host
/// module, and the layers it lay on (`under`) are kept for the machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeftOver {
    pub region: RegionName,
    pub own: MemoryLayerName,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub under: Vec<MemoryLayerName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<String>,
    /// For layers kept because the module refused their forget: how many
    /// regions this worker had removed then; tried again only after more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused_at: Option<u64>,
}

impl LeftOver {
    /// Every layer the entry stands for: a region's, the ones it lies on and
    /// its own; what is kept for a machine, every layer kept.
    pub fn layers(&self) -> impl Iterator<Item = &MemoryLayerName> {
        self.under
            .iter()
            .chain(self.kept.is_none().then_some(&self.own))
    }
}

/// Every machine's regions left over here.
pub type LeftOvers = BTreeMap<MachineId, Vec<LeftOver>>;

/// The attempts whose regions a test has swept for left-overs right after
/// they are made, before they are among those being received.
#[cfg(test)]
pub static SWEPT_WHEN_MADE: std::sync::Mutex<BTreeSet<String>> =
    std::sync::Mutex::new(BTreeSet::new());

/// Where the regions left over are kept: beside the file of what the worker
/// holds.
pub fn path(held: &Path) -> PathBuf {
    held.with_file_name("left-over.json")
}

/// The regions left over that the file at `path` names, as a start reads it:
/// none when there is no file. One there that does not read stops the worker
/// in words that name it: regions left over forgotten would be neither kept
/// nor given back.
pub fn load(path: &Path) -> anyhow::Result<LeftOvers> {
    Ok(durable::read_kept_as(path, "the regions left over")?.unwrap_or_default())
}

/// The region name of the one entry a machine has for what is kept for it:
/// no region has it, and the entry is found by its machine, never by it.
const KEPT: &str = "kept";

/// How long a forget the host module refused waits before it is tried again
/// when no region was removed or merged meanwhile: the backstop for a failure
/// that passes on a retry.
#[cfg(not(test))]
const RETRY_REFUSED: std::time::Duration = std::time::Duration::from_secs(300);
#[cfg(test)]
const RETRY_REFUSED: std::time::Duration = std::time::Duration::from_millis(300);

/// How many forgets done lately are remembered, by name, for `add_kept`.
const RECENT_FORGETS: usize = 4096;

/// The layers being forgotten now, each with how many forgets of it are
/// under way (two may race, and the one that finds it missing at once must
/// not clear the other's mark), and the last ones forgotten, each with its
/// number: a name is written in the file only for a layer that is neither
/// (`add_kept`), so that the file never names a layer that went. Past the
/// last [`RECENT_FORGETS`], a forget is no longer remembered: a name added by
/// an `add_kept` that began before it and took that long would be stale, and
/// is found missing by the next decision on it (held() answers no such layer)
/// and dropped there.
#[derive(Default)]
pub struct Forgets {
    marked: BTreeMap<MemoryLayerName, u32>,
    pub(super) done: u64,
    recent: std::collections::VecDeque<(MemoryLayerName, u64)>,
}

impl Forgets {
    /// Marks `layer` as being forgotten, once more.
    pub(super) fn mark(&mut self, layer: &MemoryLayerName) {
        *self.marked.entry(layer.clone()).or_default() += 1;
    }

    /// Ends one forget of `layer`, counting it as forgotten when it was; the
    /// mark goes with the last forget under way.
    pub(super) fn ended(&mut self, layer: &MemoryLayerName, forgotten: bool) {
        if let Some(under_way) = self.marked.get_mut(layer) {
            *under_way -= 1;
            if *under_way == 0 {
                self.marked.remove(layer);
            }
        }
        if forgotten {
            self.done += 1;
            self.recent.push_back((layer.clone(), self.done));
            if self.recent.len() > RECENT_FORGETS {
                self.recent.pop_front();
            }
        }
    }

    /// Whether `layer` is being forgotten, or was forgotten after `since`.
    pub(super) fn going(&self, layer: &MemoryLayerName, since: u64) -> bool {
        self.marked.contains_key(layer)
            || self
                .recent
                .iter()
                .any(|(forgotten, at)| forgotten == layer && *at > since)
    }
}

/// Why layers whose forget the host module refused or failed are kept: the
/// next sweep tries them again.
const REFUSED: &str = "their forget was refused or failed, and is tried again";

/// Whose a region a left-over entry names is, as the host module lists it.
enum Listed {
    Its,
    Another,
    Not,
    Unknown(String),
}

/// What became of one region left over when it was asked to go: removed,
/// its layers given up or kept for its machine; still mapped; or not removed.
enum Removal {
    Removed,
    StillMapped,
    Kept,
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Removes `region` from the host module, counting it when it goes: what
    /// the module refused to forget may be allowed now.
    pub(super) fn remove_counted(&self, region: &RegionName) -> anyhow::Result<Outcome> {
        let outcome = self.parts.memory.remove(region)?;
        if outcome == Outcome::Done {
            self.regions_removed
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        Ok(outcome)
    }

    /// Keeps the record as `left` has it: its bytes and generation taken
    /// under the guard, the file written once the guard is let go.
    pub(super) fn keep_left_over(
        &self,
        left: std::sync::MutexGuard<'_, LeftOvers>,
        keeping: durable::Keeping,
    ) {
        let generation = self.left_over_file.generation();
        let content = match left.is_empty() {
            true => Ok(durable::Content::Gone),
            false => serde_json::to_vec_pretty(&*left).map(durable::Content::Bytes),
        };
        drop(left);
        match content {
            Ok(content) => self
                .left_over_file
                .keep(&*self.steps, generation, content, keeping),
            Err(error) => tracing::error!("cannot keep the regions left over: {error:#}"),
        }
    }

    /// Keeps `region` of machine `id`'s let-go attempt as left over: it is
    /// removed once nothing maps it any more.
    pub(super) fn leave_over(
        &self,
        id: &MachineId,
        region: &HeldRegion,
        keeping: durable::Keeping,
    ) {
        let attempt = lock(&self.expecting)
            .get(id)
            .map(|expected| expected.attempt.clone());
        let mut left = lock(&self.left_over);
        left.entry(id.clone()).or_default().push(LeftOver {
            region: region.name.clone(),
            own: region.own.clone(),
            under: region.under.clone(),
            attempt,
            kept: None,
            refused_at: None,
        });
        self.keep_left_over(left, keeping);
    }

    /// Keeps `layers` for machine `id`, with why: added to the machine's one
    /// entry for them (made when it has none), whose reason becomes this one.
    /// Only layers the host module still holds are named, read under the lock
    /// every forget holds through its own check and forget (forget_unused):
    /// the file never names a layer after it went. Written only when it
    /// changes; says whether it did.
    pub(super) fn add_kept(
        &self,
        id: &MachineId,
        layers: &BTreeSet<MemoryLayerName>,
        reason: &str,
    ) -> bool {
        if layers.is_empty() {
            return false;
        }
        // Asked of the module before the lock, which no module call waits
        // under; a layer being forgotten, or forgotten since this began, is
        // going and never named (the machine brings it again if it needs it).
        let since = lock(&self.forgets).done;
        let held: Vec<MemoryLayerName> = layers
            .iter()
            .filter(|layer| self.parts.memory.held(layer).is_ok())
            .cloned()
            .collect();
        let mut left = lock(&self.left_over);
        let held: Vec<MemoryLayerName> = {
            let forgets = lock(&self.forgets);
            held.into_iter()
                .filter(|layer| !forgets.going(layer, since))
                .collect()
        };
        if held.is_empty() {
            return false;
        }
        let entries = left.entry(id.clone()).or_default();
        let changed = match entries.iter_mut().find(|entry| entry.kept.is_some()) {
            Some(kept) => {
                let mut changed = false;
                for layer in held {
                    if !kept.under.contains(&layer) {
                        kept.under.push(layer);
                        changed = true;
                    }
                }
                if kept.kept.as_deref() != Some(reason) {
                    kept.kept = Some(reason.to_owned());
                    kept.refused_at = None;
                    changed = true;
                }
                changed
            }
            None => {
                entries.push(LeftOver {
                    region: RegionName::from(KEPT),
                    own: MemoryLayerName::from(""),
                    under: held,
                    attempt: None,
                    kept: Some(reason.to_owned()),
                    refused_at: None,
                });
                true
            }
        };
        if changed {
            self.keep_left_over(left, durable::Keeping::Synced);
        }
        changed
    }

    /// Decides for `layers` of machine `id`, which the file names already (a
    /// path names them before it lets go of what held them) or which go with
    /// `region`: kept for the machine while it is still this worker's to run
    /// (`kept_for`), said with why; else given up, the ones the module refuses
    /// kept named with how many regions were removed by then (tried again only
    /// after more), and the rest taken out of the machine's entry.
    fn settle_kept(
        &self,
        id: &MachineId,
        layers: &BTreeSet<MemoryLayerName>,
        region: Option<&RegionName>,
    ) {
        if layers.is_empty() {
            return;
        }
        if let Some(reason) = self.kept_for(id) {
            if self.add_kept(id, layers, &reason) {
                tracing::info!(%id, layers = ?layers, %reason, "layers of memory are kept for the machine");
            }
            return;
        }
        let regions: BTreeSet<RegionName> = region.into_iter().cloned().collect();
        // Refusals are said the first time only, not at each try again.
        let tried_before = lock(&self.left_over).get(id).is_some_and(|entries| {
            entries
                .iter()
                .any(|entry| entry.kept.as_deref() == Some(REFUSED))
        });
        let outcome = self.give_up_layers_with(&regions, layers, Some(id), !tried_before);
        let refused = outcome.refused;
        // Out of the machine's entry: whatever is not refused, forgotten now
        // or held by another (a region, another machine's entry).
        let gone: BTreeSet<&MemoryLayerName> = layers
            .iter()
            .filter(|layer| !refused.contains(*layer))
            .collect();
        if !refused.is_empty() {
            lock(&self.refused_tried).insert(id.clone(), std::time::Instant::now());
        }
        let at = self
            .regions_removed
            .load(std::sync::atomic::Ordering::Acquire);
        let mut left = lock(&self.left_over);
        let entries = left.entry(id.clone()).or_default();
        let before = entries.clone();
        if !refused.is_empty() && !entries.iter().any(|entry| entry.kept.is_some()) {
            entries.push(LeftOver {
                region: RegionName::from(KEPT),
                own: MemoryLayerName::from(""),
                under: Vec::new(),
                attempt: None,
                kept: None,
                refused_at: None,
            });
        }
        if let Some(kept) = entries
            .iter_mut()
            .find(|entry| entry.kept.is_some() || entry.region.0 == KEPT)
        {
            kept.under.retain(|layer| !gone.contains(layer));
            if !refused.is_empty() {
                for layer in &refused {
                    if !kept.under.contains(layer) {
                        kept.under.push(layer.clone());
                    }
                }
                kept.kept = Some(REFUSED.to_owned());
                kept.refused_at = Some(at);
            }
        }
        entries.retain(|entry| {
            entry.kept.is_none() && entry.region.0 != KEPT || !entry.under.is_empty()
        });
        let changed = *entries != before;
        if entries.is_empty() {
            left.remove(id);
        }
        match changed {
            true => self.keep_left_over(left, durable::Keeping::Synced),
            false => drop(left),
        }
        if !outcome.forgotten.is_empty() {
            tracing::info!(%id, layers = ?outcome.forgotten, reason = self.given_up_because(id), "the layers of memory kept for the machine are given up");
        }
    }

    /// Why the layers under a region removed for machine `id` are kept for
    /// it, read from the cluster's state and what this worker expects: while
    /// it is still this worker's to run without having run here yet. None
    /// when they may be given up; and nothing is given up while this worker
    /// does not follow the cluster.
    pub(super) fn kept_for(&self, id: &MachineId) -> Option<String> {
        if !self.parts.cluster.follows_now() {
            return Some("this worker does not follow the cluster yet".into());
        }
        if lock(&self.expecting).contains_key(id) {
            return Some("it is expected here".into());
        }
        let state = self.parts.cluster.state();
        let node = self.node();
        let machine = state.machines.get(id)?;
        if machine.moving.as_ref() == Some(&node) {
            return Some("it is on its way here".into());
        }
        let runs_here = lock(&self.held)
            .0
            .get(id)
            .is_some_and(|held| !held.regions.is_empty());
        (machine.on.as_ref() == Some(&node)
            && matches!(
                machine.phase,
                crate::state::Phase::Running | crate::state::Phase::Paused
            )
            && !runs_here)
            .then(|| "it is placed here and has not run here yet".into())
    }

    /// Why layers kept for machine `id` are given up now, said with them.
    fn given_up_because(&self, id: &MachineId) -> &'static str {
        let state = self.parts.cluster.state();
        let node = self.node();
        let runs_here = lock(&self.held)
            .0
            .get(id)
            .is_some_and(|held| !held.regions.is_empty());
        match state.machines.get(id) {
            None => "it is gone",
            Some(_) if runs_here => "it runs here, and its own regions hold what it uses",
            Some(machine) if machine.on.as_ref() != Some(&node) => "it is placed elsewhere",
            Some(machine) if machine.phase == crate::state::Phase::Stopped => "it is stopped",
            Some(_) => "it is no longer coming to run here",
        }
    }

    /// After region `left` of machine `id` is removed from the host module
    /// (or found gone): the layers it stood for, its own among them when the
    /// module still holds it (a region frozen before its removal leaves its
    /// own behind), are kept for the machine or given up (`settle_kept`).
    pub(super) fn give_up_or_keep(&self, id: &MachineId, left: &LeftOver) {
        let mut layers: BTreeSet<MemoryLayerName> = left.layers().cloned().collect();
        if self.parts.memory.held(&left.own).is_err() {
            layers.remove(&left.own);
        }
        self.settle_kept(id, &layers, Some(&left.region));
    }

    /// Keeps `layers`, brought here for machine `id`'s pages before any
    /// region was made over them and named in the file since before the
    /// machine stopped being expected, for the machine while it is still
    /// this worker's to run, else gives them up (`settle_kept`).
    pub(super) fn give_up_or_keep_brought(
        &self,
        id: &MachineId,
        layers: &BTreeSet<MemoryLayerName>,
    ) {
        self.settle_kept(id, layers, None);
    }

    /// No longer keeps `regions` of machine `id` as left over: the machine
    /// holds them now, having run on what came in them.
    pub(super) fn not_left_over(
        &self,
        id: &MachineId,
        regions: &[HeldRegion],
        keeping: durable::Keeping,
    ) {
        let mut left = lock(&self.left_over);
        let Some(kept) = left.get_mut(id) else {
            return;
        };
        kept.retain(|region| !regions.iter().any(|held| held.name == region.region));
        if kept.is_empty() {
            left.remove(id);
        }
        self.keep_left_over(left, keeping);
    }

    /// Whether `left` was made for the attempt machine `id` is expected under
    /// now: its pages are coming, so it is no one's left over yet, whatever
    /// maps it so far.
    fn current(&self, id: &MachineId, left: &LeftOver) -> bool {
        left.attempt.as_ref().is_some_and(|attempt| {
            lock(&self.expecting)
                .get(id)
                .is_some_and(|expected| expected.attempt == *attempt)
        })
    }

    /// Removes region `left` of machine `id`, saying how many bytes of its
    /// own its pages held; the host module refuses while anything maps it (a
    /// chunk's write that still goes on through this worker's mapping, or a
    /// vmm). Removed or found gone, the layers it stood for are given up or
    /// kept for the machine (`give_up_or_keep`) before its entry goes.
    fn remove_one(&self, id: &MachineId, left: &LeftOver) -> Removal {
        // The name kept is that region's only while the host module has it
        // with the entry's own layer, or in the machine's memory: after the
        // module was loaded anew, the name may be another machine's region,
        // which is never removed for this entry. Then the region kept is gone.
        match self.listed_as(id, left) {
            Listed::Another => {
                tracing::warn!(%id, region = %left.region, "a region left over is not the host module's any more, and its name is another region's now: that region is not removed; the layers the entry stood for are given up or kept");
                self.give_up_or_keep(id, left);
                return Removal::Removed;
            }
            Listed::Unknown(why) => {
                tracing::warn!(%id, region = %left.region, "a region left over is not removed while the host module does not say whose it is: tried again later: {why}");
                return Removal::Kept;
            }
            Listed::Not => {
                // Never removed by a name the listing does not show: a paged
                // listing may miss a region while another is removed, and the
                // name may be another machine's. Left out twice in a row, it
                // is gone: what the entry stood for is given up or kept, and
                // nothing is removed.
                let key = (id.clone(), left.region.clone());
                if lock(&self.left_unlisted).insert(key.clone()) {
                    tracing::info!(%id, region = %left.region, "a region left over is not among those the host module listed: it is looked for again at the next sweep");
                    return Removal::Kept;
                }
                lock(&self.left_unlisted).remove(&key);
                tracing::info!(%id, region = %left.region, "a region left over was not listed twice in a row: it is gone, and the layers the entry stood for are given up or kept");
                self.give_up_or_keep(id, left);
                return Removal::Removed;
            }
            Listed::Its => {
                lock(&self.left_unlisted).remove(&(id.clone(), left.region.clone()));
            }
        }
        let bytes = self.parts.memory.held(&left.own).ok();
        match self.remove_counted(&left.region) {
            Ok(Outcome::InUse) => Removal::StillMapped,
            Ok(Outcome::Done) => {
                tracing::info!(%id, region = %left.region, own = %left.own, bytes = ?bytes, "a region left over from an earlier attempt's pages is removed");
                self.give_up_or_keep(id, left);
                Removal::Removed
            }
            Ok(Outcome::Missing) => {
                tracing::info!(%id, region = %left.region, "a region left over from an earlier attempt's pages is not there any more");
                self.give_up_or_keep(id, left);
                Removal::Removed
            }
            Err(error) => {
                tracing::warn!(%id, region = %left.region, "a region left over from an earlier attempt's pages is not removed: {error:#}");
                Removal::Kept
            }
        }
    }

    /// Whose the region `left` names is, as the host module lists it now:
    /// another region than the one kept (an own layer not the entry's, in a
    /// memory not machine `id`'s), the one kept, or none; unknown while the
    /// module cannot list or its listing fails, when nothing is removed.
    fn listed_as(&self, id: &MachineId, left: &LeftOver) -> Listed {
        let listed = match self.parts.memory.regions() {
            Ok(Some(listed)) => listed,
            Ok(None) => return Listed::Unknown(String::from("it cannot list its regions")),
            Err(error) => return Listed::Unknown(format!("{error:#}")),
        };
        let memory = super::memory_name(id);
        match listed.iter().find(|listed| listed.name == left.region) {
            None => Listed::Not,
            Some(listed)
                if listed.own != left.own && listed.memory.as_deref() != Some(memory.as_str()) =>
            {
                Listed::Another
            }
            Some(_) => Listed::Its,
        }
    }

    /// Takes `entry` of machine `id` out of the file, once what it stood for
    /// is given up or kept elsewhere in it.
    fn drop_entry(&self, id: &MachineId, entry: &LeftOver, keeping: durable::Keeping) {
        let mut left = lock(&self.left_over);
        if let Some(entries) = left.get_mut(id) {
            if let Some(at) = entries.iter().position(|known| known == entry) {
                entries.remove(at);
            }
            if entries.is_empty() {
                left.remove(id);
            }
        }
        self.keep_left_over(left, keeping);
    }

    /// Removes what is left over of regions made for an earlier attempt's
    /// pages of machine `id`; fails while any is still mapped, so that this
    /// attempt makes none under the same memory name over it. Each entry
    /// stays in the file until its region is removed and what it stood for is
    /// given up or kept; what is kept for the machine stays kept: this
    /// attempt may lie over it.
    pub(super) fn remove_left_over(
        &self,
        id: &MachineId,
        keeping: durable::Keeping,
    ) -> anyhow::Result<()> {
        let entries: Vec<LeftOver> = lock(&self.left_over).get(id).cloned().unwrap_or_default();
        let mut still = Vec::new();
        for entry in entries
            .into_iter()
            .filter(|entry| entry.kept.is_none() && !self.current(id, entry))
        {
            match self.remove_one(id, &entry) {
                Removal::Removed => self.drop_entry(id, &entry, keeping),
                Removal::StillMapped | Removal::Kept => still.push(entry.region.0.clone()),
            }
        }
        if !still.is_empty() {
            bail!(
                "regions made for an earlier attempt's pages of machine {id} are still in use ({}): this attempt's are not made over them",
                still.join(", ")
            );
        }
        Ok(())
    }

    /// Removes every region left over that nothing maps any more, of every
    /// machine: what the machine does since is not asked. A region a machine
    /// here holds, or one made for a machine on its way here, is never
    /// removed, even when it was left over under the same name once (the
    /// module names regions afresh only while it stays loaded); nor is one
    /// made for the attempt its machine is expected under now, which may not
    /// be among those received yet. Nothing is done while the regions being
    /// received cannot be looked at at once. What is kept for a machine is
    /// given up once it is no longer this worker's to run, its reason said
    /// anew while it is.
    pub(super) fn sweep_left_over(&self) {
        if lock(&self.left_over).is_empty() {
            return;
        }
        let Ok(receiving) = self.receiving.try_lock() else {
            return;
        };
        let mut ours: BTreeSet<RegionName> = receiving
            .values()
            .flat_map(|received| received.regions.iter().map(|region| region.name.clone()))
            .collect();
        drop(receiving);
        ours.extend(
            lock(&self.held)
                .0
                .values()
                .flat_map(|machine| machine.regions.iter().map(|region| region.name.clone())),
        );
        let listed: Vec<(MachineId, LeftOver)> = lock(&self.left_over)
            .iter()
            .flat_map(|(id, entries)| entries.iter().map(|entry| (id.clone(), entry.clone())))
            .collect();
        for (id, entry) in listed {
            if entry.kept.is_some() {
                self.sweep_kept(&id, &entry);
                continue;
            }
            if ours.contains(&entry.region) || self.current(&id, &entry) {
                continue;
            }
            if let Removal::Removed = self.remove_one(&id, &entry) {
                self.drop_entry(&id, &entry, durable::Keeping::Synced);
            }
        }
    }

    /// What is kept for machine `id`: its reason said anew while the machine
    /// is still this worker's to run; else given up (`settle_kept`). Layers
    /// the module refused are tried again only once another region went.
    fn sweep_kept(&self, id: &MachineId, entry: &LeftOver) {
        let removed = self
            .regions_removed
            .load(std::sync::atomic::Ordering::Acquire);
        let waited = lock(&self.refused_tried)
            .get(id)
            .is_none_or(|tried| tried.elapsed() >= RETRY_REFUSED);
        if entry.kept.as_deref() == Some(REFUSED)
            && entry.refused_at == Some(removed)
            && !waited
            && self.kept_for(id).is_none()
        {
            return;
        }
        self.settle_kept(id, &entry.under.iter().cloned().collect(), None);
    }
}
