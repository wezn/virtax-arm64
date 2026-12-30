use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Context, anyhow};
use virtax_init_proto::init;
use virtax_machine::proto as machine;
use virtax_vmm as vmm;

use super::{Hand, STILL_AFTER, durable, lock, phase, refused};
use crate::cluster::Cluster;
use crate::link::Order;
use crate::names::*;
use crate::state::{Change, Disk, Machine, Net, Phase, Point, State};
use crate::vmm::Processes;
use crate::waiting::{self, Source};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Has {
    pub cpus: u32,
    pub memory: u64,
    pub blocks: Vec<Disk>,
    pub nets: Vec<Net>,
}

#[derive(Debug, Default)]
pub struct Altered {
    sizes: BTreeMap<VolumeName, u64>,
    asked: Option<(u32, u64)>,
    /// The memory the machine reached for the memory asked, as this worker
    /// told the cluster, so that it is told once for each.
    reached: Option<(u64, u64)>,
    /// The conversation with the storage server the sizes were given on: a
    /// storage server started again since may not have taken them.
    conversation: u64,
}

impl From<&machine::Machine> for Has {
    fn from(held: &machine::Machine) -> Self {
        Self {
            cpus: held.cpus,
            memory: held.memory,
            blocks: held
                .blocks
                .iter()
                .map(|block| Disk {
                    name: block.name.as_str().into(),
                    volume: block.volume.as_str().into(),
                })
                .collect(),
            nets: held
                .nets
                .iter()
                .map(|net| Net {
                    name: net.name.as_str().into(),
                    address: net.address.clone(),
                    scope: None,
                    routes: Vec::new(),
                })
                .collect(),
        }
    }
}

enum Device<'a> {
    Block(&'a Disk),
    Net(&'a Net),
}

enum Told {
    Nothing,
    Answered(Box<init::BeginRequest>),
    Pending,
}

/// The point `wanted` is started from when it is another machine's: a
/// machine carried on from it, whose nets were the other machine's at the
/// point. None for a wake (a point of its own), a move or a boot.
pub(super) fn carried_from<'s>(
    state: &'s State,
    id: &MachineId,
    wanted: &Machine,
) -> Option<&'s Point> {
    wanted
        .from
        .as_ref()
        .and_then(|point| state.points.get(point))
        .filter(|point| point.of != *id)
}

impl Told {
    fn without(&self, device: &Device<'_>) -> bool {
        match (self, device) {
            (Self::Nothing, _) => true,
            (Self::Pending, _) => false,
            (Self::Answered(told), Device::Block(disk)) => !told
                .mounts
                .iter()
                .any(|mount| BlockName::from(mount.block.as_str()) == disk.name),
            (Self::Answered(told), Device::Net(net)) => !told
                .nets
                .iter()
                .any(|set| NetName::from(set.net.as_str()) == net.name),
        }
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    fn needs_alter(&self, state: &State, wanted: &Machine) -> bool {
        let Some(running) = self.running.as_ref() else {
            return false;
        };
        if running.phase != Phase::Running {
            return false;
        }
        let had = &running.has;
        if had
            .nets
            .iter()
            .any(|net| !wanted.shape.nets.iter().any(|wanted| wanted.is(net)))
        {
            return true;
        }
        if had
            .blocks
            .iter()
            .any(|disk| disk.name != wanted.shape.boot && !wanted.disks.contains(disk))
        {
            return true;
        }
        if wanted
            .shape
            .nets
            .iter()
            .any(|net| !had.nets.iter().any(|held| held.name == net.name))
        {
            return true;
        }
        if wanted.disks.iter().any(|disk| {
            disk.name != wanted.shape.boot && !had.blocks.iter().any(|held| held.name == disk.name)
        }) {
            return true;
        }
        if had.blocks.iter().any(|disk| {
            state
                .volumes
                .get(&disk.volume)
                .is_some_and(|v| running.altered.sizes.get(&disk.volume) != Some(&v.size))
        }) {
            return true;
        }
        let size = (wanted.shape.cpus, wanted.shape.memory);
        running.altered.asked != Some(size)
            && !(running.altered.asked.is_none() && (had.cpus, had.memory) == size)
    }

    pub(super) async fn alter(&mut self, state: &State, id: &MachineId, wanted: &Machine) {
        use tracing::Instrument;
        let result = if self.needs_alter(state, wanted) {
            let span = super::raft_linked(
                tracing::info_span!(
                    parent: None,
                    "virtax.machine.alter",
                    otel.name = virtax_program::telemetry::metrics::spans::MACHINE_ALTER,
                    "virtax.machine.id" = %id,
                    "virtax.raft.position" = super::raft_position(self.triggered.as_ref(), self.at),
                ),
                self.triggered.as_ref(),
            );
            let started = std::time::Instant::now();
            let res = self.change(state, id, wanted).instrument(span).await;
            crate::metered::operation(
                crate::metered::Operation::Alter,
                started,
                crate::metered::Outcome::of(&res),
            );
            res
        } else {
            self.change(state, id, wanted).await
        };
        match result {
            Ok(()) => waiting::over(id, Source::Devices),
            Err(error) => {
                tracing::warn!(%id, "the machine is not changed yet: {error:#}");
                waiting::says(id, Source::Devices, format!("{error:#}"));
            }
        }
    }

    async fn change(
        &mut self,
        state: &State,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        let Some(running) = self.running.as_ref() else {
            return Ok(());
        };
        if running.phase != Phase::Running {
            return Ok(());
        }
        let mut in_use = Vec::new();
        let had = running.has.clone();
        for net in had
            .nets
            .iter()
            .filter(|net| !wanted.shape.nets.iter().any(|wanted| wanted.is(net)))
        {
            tracing::info!(%id, net = %net.name, "the net leaves the machine");
            self.unplug(id, &Device::Net(net))
                .await
                .with_context(|| format!("net {} cannot be taken away", net.name))?;
        }
        let told = self.answered(wanted);
        for disk in had
            .blocks
            .iter()
            .filter(|disk| disk.name != wanted.shape.boot && !wanted.disks.contains(disk))
        {
            match told.without(&Device::Block(disk)) {
                true => {
                    tracing::info!(%id, block = %disk.name, "the block leaves the machine");
                    self.unplug(id, &Device::Block(disk))
                        .await
                        .with_context(|| format!("disk {} cannot be taken away", disk.name))?;
                }
                false if self.telling_for() > STILL_AFTER => in_use.push(disk.name.0.clone()),
                // At debug: alter runs at every change of the state, and this
                // holds until init lets go; past STILL_AFTER the machine says
                // the disk is in use, once, as what it waits for.
                false => {
                    tracing::debug!(%id, block = %disk.name, "the block leaves once init has let go of it");
                }
            }
        }
        match in_use.is_empty() {
            true => waiting::over(id, Source::DiskInUse),
            false => waiting::says(
                id,
                Source::DiskInUse,
                format!(
                    "disk {} is still in use inside the machine and cannot be taken away",
                    in_use.join(", ")
                ),
            ),
        }
        let has = self.has();
        for net in wanted
            .shape
            .nets
            .iter()
            .filter(|net| !has.nets.iter().any(|held| held.name == net.name))
        {
            tracing::info!(%id, net = %net.name, "the net comes to the machine");
            let added = async {
                let tap = self.tap(id, net)?;
                self.keep_held(durable::Keeping::Synced);
                self.plug(id, Plug::Net { net, tap }).await
            };
            added
                .await
                .with_context(|| format!("net {} cannot be added", net.name))?;
        }
        let coming: Vec<Disk> = wanted
            .disks
            .iter()
            .filter(|disk| {
                disk.name != wanted.shape.boot
                    && !has.blocks.iter().any(|held| held.name == disk.name)
            })
            .cloned()
            .collect();
        if !coming.is_empty() {
            self.remember_volumes(id, wanted);
            let names: Vec<String> = coming.iter().map(|disk| disk.name.0.clone()).collect();
            self.warm(id, &coming)
                .await
                .with_context(|| format!("disk {} cannot be added", names.join(", ")))?;
            // Noted as served, synced, before the machine sees the disk: a
            // new store is told of every disk a machine could have written.
            if self.mark_served() {
                self.keep_held(durable::Keeping::Synced);
            }
            for disk in &coming {
                tracing::info!(%id, block = %disk.name, "the block comes to the machine");
                self.plug(id, Plug::Block(disk))
                    .await
                    .with_context(|| format!("disk {} cannot be added", disk.name))?;
            }
        }
        self.untap_left(id, wanted, &told);
        self.remember_volumes(id, wanted);
        self.grow(state, id);
        match self.resize(id, wanted).await {
            Ok(None) => waiting::over(id, Source::Resize),
            Ok(Some(kept)) => waiting::says(id, Source::Resize, kept),
            Err(error) => {
                tracing::warn!(%id, "the machine is not resized yet: {error:#}");
                waiting::says(id, Source::Resize, format!("{error:#}"));
            }
        }
        Ok(())
    }

    /// Gives the machine's vmm the size the state wants, once for each size;
    /// what its waiting words say while its guest keeps more memory than was
    /// asked, if it does.
    async fn resize(&mut self, id: &MachineId, wanted: &Machine) -> anyhow::Result<Option<String>> {
        let Some(running) = self.running.as_mut() else {
            return Ok(None);
        };
        if let Some(why) = resizing_waits(wanted) {
            anyhow::bail!(why);
        }
        let size = (wanted.shape.cpus, wanted.shape.memory);
        if running.altered.asked == Some(size)
            || (running.altered.asked.is_none() && (running.has.cpus, running.has.memory) == size)
        {
            let kept = kept(running.has.memory, size.1);
            self.tell_reached(id, wanted);
            return Ok(kept);
        }
        let request = vmm::ResizeRequest {
            cpus: (running.has.cpus != size.0).then_some(size.0),
            memory: (running.has.memory != size.1).then_some(size.1),
        };
        tracing::info!(%id, cpus = size.0, memory = size.1, "the machine is resized");
        let busy = running
            .orders
            .resize(request)
            .await
            .map_err(refused("resize the machine"))
            .with_context(|| {
                format!(
                    "its size cannot be changed to {} processors and {} bytes of memory yet",
                    size.0, size.1
                )
            })?
            .into_inner();
        running.phase = phase(busy.phase)?;
        running.has = busy.holding.as_ref().map(Has::from).unwrap_or_default();
        running.altered.asked = Some(size);
        // A size ordered anew is told what the machine keeps of it, the same
        // size asked again among them.
        running.altered.reached = None;
        let kept = kept(running.has.memory, size.1);
        self.tell_reached(id, wanted);
        Ok(kept)
    }

    /// From the eleventh rules, tells the cluster the memory the machine has
    /// when it is not what it was resized to, as when its guest could not
    /// give up all that was asked: the vmm answers a resize once it has
    /// waited for the guest, with what the machine then has. Told once for
    /// each, and only while the record still has what was asked and the
    /// machine does not move; below the eleventh rules the record keeps what
    /// was asked, as before.
    fn tell_reached(&mut self, id: &MachineId, wanted: &Machine) {
        if !virtax_cluster::rules::eleventh_number(self.parts.cluster.rules()) {
            return;
        }
        let Some(running) = self.running.as_mut() else {
            return;
        };
        let Some((_, asked)) = running.altered.asked else {
            return;
        };
        let memory = running.has.memory;
        if running.phase != Phase::Running
            || wanted.moving.is_some()
            || wanted.shape.memory != asked
            || memory == asked
            || memory == 0
            || running.altered.reached == Some((asked, memory))
        {
            return;
        }
        running.altered.reached = Some((asked, memory));
        tracing::info!(%id, asked, memory, "the machine's guest did not give up all the memory asked: the cluster is told what it has");
        self.parts.cluster.register(Change::Reached {
            machine: id.clone(),
            asked,
            memory,
        });
    }

    fn telling_for(&self) -> Duration {
        self.running
            .as_ref()
            .and_then(|running| running.telling.as_ref())
            .map_or(Duration::ZERO, |telling| telling.since.elapsed())
    }

    fn grow(&mut self, state: &State, id: &MachineId) {
        let Some(running) = self.running.as_mut() else {
            return;
        };
        let conversation = self.shared.parts.link.heard.conversations();
        if running.altered.conversation != conversation {
            if running.altered.conversation != 0 {
                tracing::info!(%id, "the storage server started again: the sizes of the machine's volumes are given again");
                running.altered.sizes.clear();
            }
            running.altered.conversation = conversation;
        }
        for disk in &running.has.blocks {
            let Some(volume) = state.volumes.get(&disk.volume) else {
                continue;
            };
            if running.altered.sizes.get(&disk.volume) == Some(&volume.size) {
                continue;
            }
            tracing::info!(%id, volume = %disk.volume, size = volume.size, "the volume is served at its size");
            self.shared.parts.link.order(Order::Grow {
                volume: disk.volume.clone(),
                size: volume.size,
            });
            running
                .altered
                .sizes
                .insert(disk.volume.clone(), volume.size);
        }
    }

    pub(super) fn told(
        &self,
        id: &MachineId,
        wanted: &Machine,
    ) -> Option<anyhow::Result<init::BeginRequest>> {
        let begin = wanted.begin.as_ref()?;
        // A machine carried on from a point of another machine: each net's
        // address there, which its device is still named for.
        let former = carried_from(&self.parts.cluster.state(), id, wanted)
            .map(|point| point.shape.nets.clone())
            .unwrap_or_default();
        let has = &self.running.as_ref()?.has;
        // In the order the machine has them, the nets it started with and then
        // those plugged since, whatever order the cluster lists them in: init
        // sends through the first net it is told of, and a net plugged into
        // a running machine never takes the first one's place.
        let nets: Vec<Net> = has
            .nets
            .iter()
            .filter_map(|held| wanted.shape.nets.iter().find(|net| held.is(net)))
            .cloned()
            .collect();
        Some(
            crate::inside::told(begin, self.parts.nets.settings(&nets, &former)).map(|mut told| {
                // A mount is told only of the disk the record has under its
                // block's name: one held under that name that has not left
                // yet is not the record's, and init is told to let it go.
                told.mounts.retain(|mount| {
                    let block = BlockName::from(mount.block.as_str());
                    has.blocks
                        .iter()
                        .any(|disk| disk.name == block && wanted.disks.contains(disk))
                });
                told
            }),
        )
    }

    pub(super) fn tap(&mut self, id: &MachineId, net: &Net) -> anyhow::Result<String> {
        // Its own device, never another net's: the one allotted to it, or
        // one allotted now. One made for it before, under a name of its own
        // the record lists for this machine, is taken as its own.
        let listed = lock(&self.held)
            .0
            .get(id)
            .map(|entry| entry.taps.clone())
            .unwrap_or_default();
        let tap = self
            .parts
            .paths
            .taps
            .allot(&id.0, &net.name.0, &listed, &|tap| {
                self.parts.processes.has_tap(tap)
            })?;
        // A tap the record lists is not taken as there: the record outlives
        // a host's restart, which takes every tap with it, and a vmm that
        // opens a tap that is not there makes a bare one, down.
        let listed = {
            let mut held = lock(&self.held);
            let entry = held.0.entry(id.clone()).or_default();
            let listed = entry.taps.contains(&tap);
            if !listed {
                entry.taps.push(tap.clone());
            }
            listed
        };
        match &self.parts.network {
            Some(network) => {
                let address = net
                    .address
                    .parse()
                    .map_err(|_| anyhow!("{} is not an address of a net", net.address))?;
                let scope = crate::net::scope_of_net(net)
                    .ok_or_else(|| anyhow!("net {} of {id} names no routed network", net.name))?;
                if listed && !self.parts.processes.has_tap(&tap) {
                    tracing::warn!(%id, %tap, "a tap the record lists is not here, as after the host started again: it is made and set up");
                }
                network.lock().expect("the network is not poisoned").tap(
                    &tap.parse()?,
                    scope,
                    address,
                )?;
            }
            None if listed && self.parts.processes.has_tap(&tap) => {}
            None => {
                if listed {
                    tracing::warn!(%id, %tap, "a tap the record lists is not here, as after the host started again: it is made");
                }
                self.parts.processes.make_tap(&tap)?;
            }
        }
        Ok(tap)
    }

    pub(super) fn untap(&self, tap: &str) {
        let untapped = self.untap_device(tap);
        if untapped {
            self.parts.paths.taps.release(tap);
        }
    }

    /// Takes the device `tap` away: whether it is gone.
    fn untap_device(&self, tap: &str) -> bool {
        match &self.parts.network {
            Some(network) => {
                let untapped = tap.parse().and_then(|tap| {
                    network
                        .lock()
                        .expect("the network is not poisoned")
                        .untap(&tap)
                });
                match untapped {
                    Ok(()) => true,
                    Err(error) => {
                        tracing::warn!(%tap, "the tap stays: {error:#}");
                        false
                    }
                }
            }
            None => {
                self.parts.processes.remove_tap(tap);
                true
            }
        }
    }

    fn answered(&self, wanted: &Machine) -> Told {
        if wanted.begin.is_none() {
            return Told::Nothing;
        }
        match self
            .running
            .as_ref()
            .and_then(|running| running.telling.as_ref())
        {
            Some(telling) if telling.answered.load(Ordering::Acquire) => {
                Told::Answered(Box::new(telling.told.clone()))
            }
            Some(_) | None => Told::Pending,
        }
    }

    fn has(&self) -> Has {
        self.running
            .as_ref()
            .map(|running| running.has.clone())
            .unwrap_or_default()
    }

    fn untap_left(&mut self, id: &MachineId, wanted: &Machine, told: &Told) {
        let has = self.has();
        let prefix = self.parts.paths.taps.clone();
        let staying: Vec<String> = wanted
            .shape
            .nets
            .iter()
            .chain(&has.nets)
            .map(|net| crate::vmm::tap_name(&prefix, &id.0, &net.name.0))
            .collect();
        let Some(taps) = lock(&self.held).0.get(id).map(|entry| entry.taps.clone()) else {
            return;
        };
        let left: Vec<String> = taps
            .iter()
            .filter(|tap| !staying.contains(tap) && !self.routed_to(tap))
            .cloned()
            .collect();
        if left.is_empty() {
            return;
        }
        let settled = match told {
            Told::Nothing => true,
            Told::Pending => false,
            Told::Answered(told) => told
                .nets
                .iter()
                .all(|set| staying.contains(&crate::vmm::tap_name(&prefix, &id.0, &set.net))),
        };
        if !settled {
            return;
        }
        for tap in &left {
            tracing::info!(%id, %tap, "the tap of a net that left is taken away");
            self.untap(tap);
        }
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            entry.taps.retain(|tap| !left.contains(tap));
        }
        self.keep_held(durable::Keeping::Synced);
    }

    fn routed_to(&self, tap: &str) -> bool {
        let Ok(tap) = tap.parse::<virtax_network::TapName>() else {
            return false;
        };
        lock(&self.routed).as_ref().is_some_and(|routes| {
            routes
                .nets
                .iter()
                .any(|route| route.place == virtax_network::Place::Here { tap: tap.clone() })
        })
    }

    fn remember_volumes(&mut self, id: &MachineId, wanted: &Machine) {
        let has = self.has();
        let mut volumes: Vec<VolumeName> = Vec::new();
        // A block that stands in for one a woken state had and its record
        // no longer has has no volume of its own: nothing is kept for it.
        for disk in wanted.disks.iter().chain(&has.blocks) {
            if !disk.volume.0.is_empty() && !volumes.contains(&disk.volume) {
                volumes.push(disk.volume.clone());
            }
        }
        let changed = lock(&self.held).0.get_mut(id).is_some_and(|entry| {
            let changed = entry.volumes != volumes;
            entry.volumes = volumes;
            changed
        });
        if changed {
            self.keep_held(durable::Keeping::Synced);
        }
    }

    async fn plug(&mut self, id: &MachineId, plug: Plug<'_>) -> anyhow::Result<()> {
        let request = vmm::PlugRequest {
            plug: Some(match plug {
                Plug::Block(disk) => vmm::plug_request::Plug::Block(vmm::PlugBlock {
                    block: Some(machine::Block {
                        name: disk.name.0.clone(),
                        volume: disk.volume.0.clone(),
                    }),
                    file: None,
                }),
                Plug::Net { net, tap } => vmm::plug_request::Plug::Net(vmm::PlugNet {
                    net: Some(machine::Net {
                        name: net.name.0.clone(),
                        address: net.address.clone(),
                    }),
                    tap,
                }),
            }),
        };
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("{id} has no vmm here"))?;
        let busy = running
            .orders
            .plug(request)
            .await
            .map_err(refused("plug a device in"))?
            .into_inner();
        running.phase = phase(busy.phase)?;
        running.has = busy.holding.as_ref().map(Has::from).unwrap_or_default();
        Ok(())
    }

    async fn unplug(&mut self, id: &MachineId, device: &Device<'_>) -> anyhow::Result<()> {
        let request = vmm::UnplugRequest {
            unplug: Some(match device {
                Device::Block(disk) => vmm::unplug_request::Unplug::Block(disk.name.0.clone()),
                Device::Net(net) => vmm::unplug_request::Unplug::Net(net.name.0.clone()),
            }),
        };
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("{id} has no vmm here"))?;
        let busy = match running.orders.unplug(request).await {
            Ok(busy) => busy.into_inner(),
            // Gone already: the machine let it go late, after an unplug its
            // vmm answered NotGivenUp. The unplug is done.
            Err(status)
                if virtax_program::failure_detail::<machine::NoSuchDevice>(
                    &status,
                    "virtax.machine.NoSuchDevice",
                )
                .is_some() =>
            {
                tracing::info!(%id, "the machine no longer has the device: its unplug is done");
                match device {
                    Device::Block(disk) => running.has.blocks.retain(|held| held.name != disk.name),
                    Device::Net(net) => running.has.nets.retain(|held| held.name != net.name),
                }
                return Ok(());
            }
            Err(status) => return Err(refused("unplug a device")(status)),
        };
        running.phase = phase(busy.phase)?;
        running.has = busy.holding.as_ref().map(Has::from).unwrap_or_default();
        Ok(())
    }
}

enum Plug<'a> {
    Block(&'a Disk),
    Net { net: &'a Net, tap: String },
}

/// The devices a hold must find its machine's vmm holding: the machine's as
/// its record has them, or a capture's as its point names them, by name.
pub(super) struct Named<'a> {
    boot: &'a BlockName,
    disks: &'a [Disk],
    nets: &'a [Net],
    by_volume: bool,
}

impl<'a> Named<'a> {
    pub(super) fn record(machine: &'a Machine) -> Self {
        Self {
            boot: &machine.shape.boot,
            disks: &machine.disks,
            nets: &machine.shape.nets,
            by_volume: true,
        }
    }

    /// What `point` names: the machine's disks at the ask, each the disk it
    /// was; by block name alone from a cluster that lists only the point's
    /// own disks; nothing where neither is known.
    pub(super) fn point(point: &'a Point) -> Option<Self> {
        match (point.blocks.is_empty(), point.disks.is_empty()) {
            (false, _) => Some(Self {
                boot: &point.shape.boot,
                disks: &point.blocks,
                nets: &point.shape.nets,
                by_volume: true,
            }),
            (true, false) => Some(Self {
                boot: &point.shape.boot,
                disks: &point.disks,
                nets: &point.shape.nets,
                by_volume: false,
            }),
            (true, true) => None,
        }
    }

    /// Whether `held` is a disk this names, as the disk it is.
    pub(super) fn names_as_it_is(&self, held: &Disk) -> bool {
        self.names_disk(held)
    }

    fn names_disk(&self, held: &Disk) -> bool {
        self.disks.iter().any(|named| {
            named.name == held.name && (!self.by_volume || named.volume == held.volume)
        })
    }

    fn names_net(&self, held: &Net) -> bool {
        self.nets.iter().any(|named| named.is(held))
    }
}

/// A device the vmm holds that is not named, or one named that it does not
/// hold.
enum Odd<'a> {
    Disk(&'a BlockName),
    Net(&'a NetName),
}

impl Odd<'_> {
    fn said(&self) -> String {
        match self {
            Self::Disk(name) => format!("disk {name}"),
            Self::Net(name) => format!("net {name}"),
        }
    }
}

/// The first device `has` holds that `named` does not name.
fn held_not_named<'a>(has: &'a Has, named: &Named<'_>) -> Option<Odd<'a>> {
    has.blocks
        .iter()
        .find(|disk| disk.name != *named.boot && !named.names_disk(disk))
        .map(|disk| Odd::Disk(&disk.name))
        .or_else(|| {
            has.nets
                .iter()
                .find(|net| !named.names_net(net))
                .map(|net| Odd::Net(&net.name))
        })
}

/// The first device `named` names that `has` does not hold.
fn named_not_held<'b>(has: &Has, named: &Named<'b>) -> Option<Odd<'b>> {
    named
        .disks
        .iter()
        .find(|disk| {
            disk.name != *named.boot
                && !has.blocks.iter().any(|held| {
                    held.name == disk.name && (!named.by_volume || held.volume == disk.volume)
                })
        })
        .map(|disk| Odd::Disk(&disk.name))
        .or_else(|| {
            named
                .nets
                .iter()
                .find(|net| !has.nets.iter().any(|held| held.is(net)))
                .map(|net| Odd::Net(&net.name))
        })
}

/// Whether the vmm said what it holds: one that did not (a machine has a
/// processor at least) is compared with nothing.
fn said(has: &Has) -> bool {
    has.cpus > 0
}

/// Whether the vmm holds exactly the devices `named` names.
pub(super) fn holds_what_is_named(has: &Has, named: &Named<'_>) -> bool {
    said(has) && held_not_named(has, named).is_none() && named_not_held(has, named).is_none()
}

/// A change of the machine's devices, as its record has them, that its vmm,
/// holding `has` in `phase`, has not made yet, in the words a hibernation or
/// a move that finds it waits or is called off with: none when the vmm has
/// what the record has.
pub(super) fn change_under_way(has: &Has, phase: Phase, record: &Machine) -> Option<String> {
    if !said(has) {
        return None;
    }
    let named = Named::record(record);
    let leaving = held_not_named(has, &named);
    let coming = named_not_held(has, &named);
    let why = match (leaving, coming) {
        (None, None) => return None,
        _ if phase == Phase::Paused => {
            String::from("a change made while it was paused has not taken effect: resume it first")
        }
        (Some(Odd::Disk(name)), _) => format!("its disk {name} is still in use inside the machine"),
        (Some(Odd::Net(name)), _) => format!("its net {name} has not been taken away yet"),
        (None, Some(odd)) => format!("its {} has not been given to it yet", odd.said()),
    };
    Some(why)
}

/// A disk the vmm still holds that the record no longer has, in the words a
/// hibernation waits with: the guest lets go of it, and writes out what it
/// held for it, only when it runs. Even a paused machine's hibernation waits
/// for it; none when there is no such disk.
pub(super) fn disk_leaving(has: &Has, phase: Phase, record: &Machine) -> Option<String> {
    if !said(has) {
        return None;
    }
    let named = Named::record(record);
    has.blocks
        .iter()
        .any(|disk| disk.name != *named.boot && !named.names_disk(disk))
        .then(|| change_under_way(has, phase, record))
        .flatten()
}

/// Why a capture of a machine whose vmm holds `has` is not taken now, when
/// its point names `named` and the machine's record has `record`: its vmm
/// holds a device the point does not name, which came after the point was
/// asked (the record has it) or is still leaving (the record has it no
/// more). One the point names that the vmm no longer holds does not stop
/// it: the cluster fails such a point from the word, which names no top for
/// that disk.
pub(super) fn capture_waits(
    has: &Has,
    phase: Phase,
    named: &Named<'_>,
    record: &Machine,
) -> Option<String> {
    if !said(has) {
        return None;
    }
    let recorded = Named::record(record);
    // A disk held under a block name the point names as another disk, which
    // the record has: it was given under that name after the ask, in the
    // place of the point's. It is left out of the hold, so the point lacks
    // that disk and fails, never waits for one that will not come back.
    let swapped_since = |held: &Disk| {
        named.disks.iter().any(|disk| disk.name == held.name) && recorded.names_disk(held)
    };
    // A device the vmm holds that the point does not name came after the
    // ask when the record has it as it is, and is still leaving when not.
    let held_disk = has
        .blocks
        .iter()
        .find(|disk| disk.name != *named.boot && !named.names_disk(disk) && !swapped_since(disk));
    let held_net = has.nets.iter().find(|net| !named.names_net(net));
    let odd = match (held_disk, held_net) {
        (Some(disk), _) => (Odd::Disk(&disk.name), recorded.names_disk(disk)),
        (None, Some(net)) => (Odd::Net(&net.name), recorded.names_net(net)),
        // A device the point names that the vmm does not hold yet, which the
        // record still has as it is: given while the machine was paused, or
        // not given yet. The capture waits for it. One the record no longer
        // has is left out, so that the point fails for it.
        (None, None) => {
            let coming = named
                .disks
                .iter()
                .find(|disk| {
                    disk.name != *named.boot
                        && !has.blocks.iter().any(|held| held.name == disk.name)
                        && recorded.names_disk(disk)
                })
                .is_some()
                || named.nets.iter().any(|net| {
                    !has.nets.iter().any(|held| held.is(net)) && recorded.names_net(net)
                });
            return coming
                .then(|| change_under_way(has, phase, record))
                .flatten();
        }
    };
    match odd {
        (odd, true) => Some(format!(
            "its {} came to it after the point was asked",
            odd.said()
        )),
        (_, false) => change_under_way(has, phase, record),
    }
}

/// What a machine waits with while its guest keeps `has` bytes of memory
/// where `asked` were asked: none once it has no more than was asked.
fn kept(has: u64, asked: u64) -> Option<String> {
    (has > asked).then(|| {
        format!(
            "its size cannot be changed yet: its guest keeps {} MiB where {} MiB were asked",
            has >> 20,
            asked >> 20
        )
    })
}

/// Why a machine is not resized now, if it is not: a machine that moves is
/// neither resized nor given or relieved of processors until its move is
/// over, since what is prepared for it on the other worker is built as it is.
fn resizing_waits(wanted: &Machine) -> Option<String> {
    wanted
        .moving
        .as_ref()
        .map(|to| format!("it is resized once its move to {to} is over"))
}

#[cfg(test)]
mod moving_tests {
    use super::*;

    #[test]
    fn a_machine_that_moves_is_not_resized_until_its_move_is_over() {
        let mut machine = Machine {
            interrupt_controller: crate::state::InterruptController::GicV3,
            most: None,
            shape: crate::state::Shape {
                cpus: 2,
                memory: 1 << 30,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: crate::state::Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: Vec::new(),
            on: Some(NodeName::from("worker-0")),
            phase: crate::state::Phase::Running,
            wanted: crate::state::Phase::Running,
            from: None,
            regions: Vec::new(),
            moving: None,
            gently: None,
            held_still_at_most: None,
            ended: None,
            arriving: None,
            begin: None,
        };
        assert_eq!(resizing_waits(&machine), None);
        machine.moving = Some(NodeName::from("worker-1"));
        assert_eq!(
            resizing_waits(&machine).as_deref(),
            Some("it is resized once its move to worker-1 is over")
        );
    }
}
