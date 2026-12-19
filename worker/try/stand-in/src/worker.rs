use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use tokio::sync::Mutex;
use virtax_machine::proto as machine;
use virtax_vmm as vmm;

use crate::cluster::{Cluster, Served};
use crate::config::Config;
use crate::control::Request;
use crate::host::{Module, Outcome, Present};
use crate::link::{Link, Order};
use crate::names::*;
use crate::record::{
    Disk, Kept, Machine, MachineIs, MemoryLayer, Point, Record, Region, Saved, Shape,
};
use crate::vmm::{Tap, Vmm};

const BOOTING: Duration = Duration::from_secs(120);
const FREEZING: Duration = Duration::from_secs(30);
const SAVING: Duration = Duration::from_secs(600);
const BRINGING: Duration = Duration::from_secs(600);
const ANSWERING: Duration = Duration::from_secs(30);
const LETTING_GO: Duration = Duration::from_secs(10);
const WARMING: Duration = Duration::from_secs(120);
const FETCHING: Duration = Duration::from_secs(60);
const DROPPING: Duration = Duration::from_secs(600);
const UP: &str = "virtax-guest: up";
const MIB: u64 = 1 << 20;
const BACKEND: &str = "blocks served by virtax-worker storage over vhost-user-blk";

struct Local {
    vmm: Vmm,
    tap: Tap,
}

pub struct Worker {
    config: Config,
    cluster: Arc<Cluster>,
    link: Link,
    local: Mutex<BTreeMap<MachineId, Local>>,
    saving: Mutex<BTreeSet<MemoryLayerName>>,
    taps: AtomicU32,
    budget: crate::budget::Budget,
}

type Lines = Vec<String>;

fn ms(time: Duration) -> String {
    format!("{:.1} ms", time.as_secs_f64() * 1000.0)
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / MIB as f64)
}

fn listed<T: std::fmt::Display>(items: &[T]) -> String {
    items
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" < ")
}

fn memory_name(machine: &MachineId) -> String {
    format!("virtax-{machine}")
}

fn status(what: &str) -> impl FnOnce(tonic::Status) -> anyhow::Error + '_ {
    move |status| {
        anyhow!(
            "the vmm refused to {what}: {} ({:?})",
            status.message(),
            status.code()
        )
    }
}

impl Worker {
    pub fn new(
        config: Config,
        cluster: Arc<Cluster>,
        link: Link,
        limit: crate::budget::Limit,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            config,
            cluster,
            link,
            local: Mutex::new(BTreeMap::new()),
            saving: Mutex::new(BTreeSet::new()),
            taps: AtomicU32::new(0),
            budget: crate::budget::Budget::new(limit),
        })
    }

    fn module(&self) -> anyhow::Result<Module> {
        Module::open()
    }

    fn node(&self) -> &NodeName {
        &self.cluster.node
    }

    pub async fn serve(&self, request: Request) -> anyhow::Result<Lines> {
        match request {
            Request::Volume { volume, size, over } => self.volume(volume, size, &over),
            Request::Create {
                machine,
                cpus,
                memory,
                disks,
                boot,
                address,
            } => {
                let shape = Shape {
                    cpus,
                    memory,
                    boot,
                    address,
                };
                self.create(machine, shape, disks).await
            }
            Request::Capture { machine, point } => {
                self.capture(&machine, point, Kept::ForCallers).await
            }
            Request::Ready { point } => self.ready(&point).await,
            Request::CarryOn { point, machine } => self.carry_on(&point, machine).await,
            Request::Hibernate { machine } => self.hibernate(&machine).await,
            Request::Wake { machine } => self.wake(&machine).await,
            Request::Remove { machine } => self.remove(&machine).await,
            Request::Run { machine, command } => self.run(&machine, &command).await,
            Request::Import { layer, file } => self.import(layer, file).await,
            Request::Show => Ok(self.cluster.read(show)),
            Request::Module => self.module_left(),
            Request::Memory { machine } => self.memory(&machine),
            Request::Drop => self.drop_local().await,
            Request::Quit => Ok(vec!["virtax-stand-in: quitting".into()]),
        }
    }

    async fn import(&self, layer: LayerName, file: std::path::PathBuf) -> anyhow::Result<Lines> {
        let size = std::fs::metadata(&file)?.len();
        self.budget.spend(size, "importing a layer")?;
        let cluster = self.cluster.clone();
        let pools = self.config.pools.clone();
        let local = self.config.work.join("import");
        let since = Instant::now();
        let named = layer.clone();
        let (size, data) = tokio::task::spawn_blocking(move || {
            crate::import::import(&cluster, &pools, &local, &named, &file)
        })
        .await??;
        let segments = self.cluster.read(|record| {
            record
                .layers
                .get(&layer)
                .map_or(0, |found| found.segments.len())
        });
        Ok(vec![format!(
            "virtax-stand-in: imported frozen layer {layer} of {} ({} of data) into the pool in {}, in {segments} segments, written by the stand-in through the storage engine",
            mib(size),
            mib(data),
            ms(since.elapsed())
        )])
    }

    fn volume(&self, volume: VolumeName, size: u64, over: &[LayerName]) -> anyhow::Result<Lines> {
        let live = self
            .cluster
            .change(|record| record.add_volume(volume.clone(), size, over))??;
        Ok(vec![format!(
            "virtax-stand-in: volume {volume} of {} over {} with live layer {live}",
            mib(size),
            listed(over)
        )])
    }

    async fn create(&self, id: MachineId, shape: Shape, disks: Vec<Disk>) -> anyhow::Result<Lines> {
        let node = self.node().clone();
        let sizes: u64 = self.cluster.read(|record| {
            disks
                .iter()
                .filter_map(|disk| record.volumes.get(&disk.volume))
                .map(|volume| volume.size)
                .sum()
        });
        self.budget
            .spend(sizes, "a machine's disks, read and pushed")?;
        self.cluster.change(|record| {
            if record.machines.contains_key(&id) {
                bail!("machine {id} exists already");
            }
            for disk in &disks {
                let volume = record
                    .volumes
                    .get_mut(&disk.volume)
                    .ok_or_else(|| anyhow!("no such volume {}", disk.volume))?;
                if volume.live.is_none() {
                    bail!(
                        "{} is frozen: no machine can have it as a block",
                        disk.volume
                    );
                }
                if let Some(other) = &volume.open {
                    bail!("{} is open on {other}", disk.volume);
                }
                volume.open = Some(node.clone());
            }
            Ok(())
        })??;
        self.warm(&disks);
        let own = self.cluster.change(Record::fresh_memory_layer)?;
        let region = self.module()?.create(shape.memory, &[], &own)?;
        self.module()?.map(&region.name, &memory_name(&id))?;
        self.cluster.change(|record| {
            record.machines.insert(
                id.clone(),
                Machine {
                    shape: shape.clone(),
                    disks: disks.clone(),
                    is: MachineIs::Running {
                        on: node.clone(),
                        region: region.name.clone(),
                        under: Vec::new(),
                        own: region.own.clone(),
                    },
                },
            )
        })?;
        let mut lines = vec![format!(
            "virtax-stand-in: machine {id}: region {} of {} with own layer {}",
            region.name,
            mib(shape.memory),
            region.own
        )];
        lines.extend(self.disk_lines(&disks));
        lines.push(self.warmed(&disks).await?);
        let started = self.start(&id, &shape, &disks, None).await?;
        let mut local = self.local.lock().await;
        let held = local.get_mut(&id).context("the machine has no vmm")?;
        let up = held.vmm.console.wait(UP, BOOTING).await?;
        lines.push(format!(
            "virtax-stand-in: machine {id} booted in {} (take {}, start {}), {BACKEND}: {up}",
            ms(started.since.elapsed()),
            ms(started.take),
            ms(started.start)
        ));
        Ok(lines)
    }

    fn point_memory(&self, point: &PointId) -> Vec<MemoryLayerName> {
        self.cluster.read(|record| {
            record
                .points
                .get(point)
                .map(|found| found.layers().cloned().collect())
                .unwrap_or_default()
        })
    }

    fn warm(&self, disks: &[Disk]) {
        for disk in disks {
            self.cluster.here(|here| here.served.remove(&disk.volume));
            self.link.order(Order::Warm(disk.volume.clone()));
        }
    }

    async fn warmed(&self, disks: &[Disk]) -> anyhow::Result<String> {
        let since = Instant::now();
        let volumes: Vec<VolumeName> = disks.iter().map(|disk| disk.volume.clone()).collect();
        self.cluster
            .until_here(
                WARMING,
                "the storage server to say each volume is warm",
                |order| matches!(order, Order::Warm(volume) if volumes.contains(volume)),
                |here| {
                    volumes
                        .iter()
                        .all(|volume| here.served.get(volume) == Some(&Served::Warm))
                        .then_some(())
                },
            )
            .await?;
        Ok(format!(
            "virtax-stand-in: virtax-worker storage told each volume warm, its whole map there, {} after the order; the vmm starts only now: {}",
            ms(since.elapsed()),
            listed(&volumes)
        ))
    }

    async fn drop_volumes(&self, disks: &[Disk]) -> anyhow::Result<Lines> {
        let since = Instant::now();
        let volumes: Vec<VolumeName> = disks.iter().map(|disk| disk.volume.clone()).collect();
        for volume in &volumes {
            self.cluster.here(|here| here.served.remove(volume));
            self.link.order(Order::Drop(volume.clone()));
        }
        self.cluster
            .until_here(
                DROPPING,
                "the storage server to say each volume is dropped",
                |order| matches!(order, Order::Drop(volume) if volumes.contains(volume)),
                |here| {
                    volumes
                        .iter()
                        .all(|volume| here.served.get(volume) == Some(&Served::Dropped))
                        .then_some(())
                },
            )
            .await?;
        Ok(vec![format!(
            "virtax-stand-in: virtax-worker storage pushed what it had and dropped {} from this worker in {}",
            listed(&volumes),
            ms(since.elapsed())
        )])
    }

    async fn state_of(&self, point: &PointId) -> anyhow::Result<(Saved, Lines)> {
        if let Some(state) = self.cluster.here(|here| here.states.get(point).cloned()) {
            return Ok((state, Vec::new()));
        }
        let since = Instant::now();
        self.link.order(Order::Fetch(point.clone()));
        let state = self
            .cluster
            .until_here(
                FETCHING,
                "the storage server to bring the point's state",
                |order| matches!(order, Order::Fetch(fetched) if fetched == point),
                |here| here.states.get(point).cloned(),
            )
            .await?;
        let line = format!(
            "virtax-stand-in: this worker lacked {point}'s state; virtax-worker storage brought it from the pool, {} bytes, in {}",
            state.0.len(),
            ms(since.elapsed())
        );
        Ok((state, vec![line]))
    }

    async fn carried(&self, point: &PointId, found: &Point) -> anyhow::Result<(Carried, Lines)> {
        let [region] = found.memory.as_slice() else {
            bail!(
                "{point} has {} regions of memory, and the stand-in gives a machine one",
                found.memory.len()
            );
        };
        let (state, lines) = self.state_of(point).await?;
        Ok((
            Carried {
                shape: found.shape.clone(),
                state,
                memory: region.layers.clone(),
            },
            lines,
        ))
    }

    fn disk_lines(&self, disks: &[Disk]) -> Lines {
        self.cluster.read(|record| {
            disks
                .iter()
                .filter_map(|disk| {
                    let volume = record.volumes.get(&disk.volume)?;
                    Some(format!(
                        "virtax-stand-in: block {} is volume {} of {}, {} layers deep: {}",
                        disk.name,
                        disk.volume,
                        mib(volume.size),
                        volume.depth(),
                        listed(&volume.chain().cloned().collect::<Vec<_>>())
                    ))
                })
                .collect()
        })
    }

    async fn start(
        &self,
        id: &MachineId,
        shape: &Shape,
        disks: &[Disk],
        state: Option<&Saved>,
    ) -> anyhow::Result<Started> {
        let work = &self.config.work;
        let index = self.taps.fetch_add(1, Ordering::Relaxed);
        let tap = Tap::make(&self.config.prefix, index)?;
        let spawned = Vmm::spawn(
            &self.config.vmm,
            &crate::vmm::socket(work, &id.0),
            &self.config.blocks,
            &work.join(format!("vmm-{id}.log")),
            &work.join(format!("console-{id}.log")),
        )
        .await;
        let mut vmm = match spawned {
            Ok(vmm) => vmm,
            Err(error) => {
                tap.remove();
                return Err(error);
            }
        };
        let since = Instant::now();
        let taken = vmm
            .orders
            .take(vmm::TakeRequest {
                machine: Some(machine::Machine {
                    id: id.0.clone(),
                    cpus: shape.cpus,
                    memory: shape.memory,
                    most: Some(machine::Most {
                        cpus: shape.cpus,
                        memory: shape.memory,
                    }),
                    blocks: disks
                        .iter()
                        .map(|disk| machine::Block {
                            name: disk.name.0.clone(),
                            volume: disk.volume.0.clone(),
                        })
                        .collect(),
                    boot: Some(machine::Boot {
                        by: machine::boot::By::Kernel.into(),
                        block: shape.boot.0.clone(),
                    }),
                    nets: vec![machine::Net {
                        name: "eth0".into(),
                        address: shape.address.clone(),
                    }],
                }),
                fittings: Some(vmm::Fittings {
                    interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3
                        .into(),
                    seen: None,
                    boot: Some(vmm::fittings::Boot::Kernel(vmm::KernelBoot {
                        kernel: self.config.kernel.display().to_string(),
                        command_line: format!(
                            "console=ttyS0 root=/dev/vda rw init=/init panic=-1 virtax_address={}",
                            shape.address
                        ),
                        initramfs: None,
                    })),
                    taps: vec![vmm::Tap {
                        net: "eth0".into(),
                        tap: tap.tap.clone(),
                        largest: None,
                    }],
                    memory: Some(memory_name(id)),
                    assets: None,
                    files: Vec::new(),
                    state: state.map(|saved| vmm::Saved {
                        bytes: saved.0.clone(),
                    }),
                }),
            })
            .await;
        let take = since.elapsed();
        let started = match taken {
            Ok(_) => vmm
                .orders
                .start(vmm::StartRequest { paused: None })
                .await
                .map(|_| ()),
            Err(status) => Err(status),
        };
        let start = since.elapsed() - take;
        if let Err(status) = started {
            let failed = status_failure(status);
            tracing::error!(%id, "{failed:#}");
            let _ = vmm.end().await;
            tap.remove();
            return Err(failed);
        }
        tracing::info!(%id, pid = ?vmm.pid(), tap = %tap.tap, "the machine runs");
        self.local
            .lock()
            .await
            .insert(id.clone(), Local { vmm, tap });
        Ok(Started { since, take, start })
    }

    async fn capture(&self, id: &MachineId, point: PointId, kept: Kept) -> anyhow::Result<Lines> {
        let (shape, disks, region, under_before) = self.cluster.read(|record| {
            if record.points.contains_key(&point) {
                bail!("point {point} exists already");
            }
            let found = record
                .machines
                .get(id)
                .ok_or_else(|| anyhow!("no such machine {id}"))?;
            match &found.is {
                MachineIs::Running {
                    on, region, under, ..
                } if on == self.node() => Ok((
                    found.shape.clone(),
                    found.disks.clone(),
                    region.clone(),
                    under.clone(),
                )),
                other => bail!("machine {id} does not run here: {other:?}"),
            }
        })?;
        let own = self.cluster.change(Record::fresh_memory_layer)?;
        let lives: Vec<(VolumeName, LayerName)> = self.cluster.change(|record| {
            disks
                .iter()
                .map(|disk| (disk.volume.clone(), record.fresh_layer(&disk.volume.0)))
                .collect()
        })?;
        let mut local = self.local.lock().await;
        let held = local.get_mut(id).context("the machine has no vmm here")?;

        let since = Instant::now();
        held.vmm
            .orders
            .pause(vmm::PauseRequest {})
            .await
            .map_err(status("pause"))?;
        let paused = since.elapsed();
        let still = async {
            let saved = held
                .vmm
                .orders
                .save(vmm::SaveRequest {})
                .await
                .map_err(status("save"))?
                .into_inner();
            let save = since.elapsed() - paused;
            let frozen = self.module()?.freeze(&region, &own)?;
            anyhow::Ok((saved, save, frozen))
        }
        .await;
        let (saved, save, frozen) = match still {
            Ok(still) => still,
            Err(error) => {
                if let Err(status) = held.vmm.orders.resume(vmm::ResumeRequest {}).await {
                    tracing::error!(%id, %status, "the machine stays paused");
                }
                return Err(error);
            }
        };
        let freeze = since.elapsed() - paused - save;
        for (volume, live) in &lives {
            self.link.order(Order::Freeze {
                volume: volume.clone(),
                live: live.clone(),
            });
        }
        let waited = self
            .cluster
            .until(
                FREEZING,
                "the storage server to say each disk is frozen",
                |order| matches!(order, Order::Freeze { live, .. } if lives.iter().any(|(_, ours)| ours == live)),
                |record| {
                    lives
                        .iter()
                        .all(|(volume, live)| {
                            record
                                .volumes
                                .get(volume)
                                .is_some_and(|found| found.live.as_ref() == Some(live))
                        })
                        .then_some(())
                },
            )
            .await;
        let disks_frozen = since.elapsed() - paused - save - freeze;
        let resumed = match (&waited, &kept) {
            (Ok(()), Kept::ForCallers) | (Err(_), _) => {
                held.vmm
                    .orders
                    .resume(vmm::ResumeRequest {})
                    .await
                    .map_err(status("resume"))?;
                Some(since.elapsed())
            }
            (Ok(()), Kept::ForTheMachineAlone) => None,
        };
        drop(local);
        waited?;

        let layers = frozen.under.clone();
        let saved = Saved(saved.bytes);
        let state_size = saved.0.len();
        let node = self.node().clone();
        let point_disks: Vec<Disk> = disks
            .iter()
            .map(|disk| Disk {
                name: disk.name.clone(),
                volume: format!("{point}.{}", disk.name).into(),
            })
            .collect();
        self.cluster.change(|record| {
            for layer in &layers {
                if record.memory.contains_key(layer) {
                    if !under_before.contains(layer) {
                        bail!(
                            "the module named a layer {layer}, which the cluster has already for another layer"
                        );
                    }
                    continue;
                }
                record.memory.insert(
                    layer.clone(),
                    MemoryLayer {
                        size: shape.memory,
                        segments: Vec::new(),
                        whole: false,
                        here: BTreeSet::from([node.clone()]),
                    },
                );
            }
            for (disk, taken) in disks.iter().zip(&point_disks) {
                record
                    .frozen_disk(&disk.volume, taken.volume.clone())
                    .map_err(|refused| anyhow!("{refused}"))?;
            }
            if let Some(found) = record.machines.get_mut(id)
                && let MachineIs::Running { under, own, .. } = &mut found.is
            {
                *under = layers.clone();
                *own = frozen.own.clone();
            }
            record.points.insert(
                point.clone(),
                Point {
                    of: id.clone(),
                    taken_on: node.clone(),
                    kept_for: kept.clone(),
                    shape: shape.clone(),
                    memory: vec![Region {
                        at: 0,
                        size: shape.memory,
                        layers: layers.clone(),
                    }],
                    disks: point_disks.clone(),
                    kept: false,
                    segments: Vec::new(),
                },
            );
            Ok(())
        })??;
        self.cluster
            .here(|here| here.states.insert(point.clone(), saved.clone()));
        self.link.order(Order::Keep {
            point: point.clone(),
            state: saved,
        });
        let unsaved: Vec<MemoryLayerName> = self.cluster.read(|record| {
            layers
                .iter()
                .filter(|layer| record.memory.get(*layer).is_some_and(|found| !found.whole))
                .cloned()
                .collect()
        });
        self.budget.spend(
            shape.memory * unsaved.len() as u64,
            "saving a point's memory",
        )?;
        {
            let mut saving = self.saving.lock().await;
            for layer in &unsaved {
                if saving.insert(layer.clone()) {
                    self.link.order(Order::Save(layer.clone()));
                }
            }
        }

        let mut lines = Vec::new();
        match resumed {
            Some(resumed) => lines.push(format!(
                "virtax-stand-in: captured {id} as {point}: held still {} (pause {}, save {} of {state_size} bytes, memory frozen {}, disks frozen by virtax-worker storage {}, resume {})",
                ms(resumed),
                ms(paused),
                ms(save),
                ms(freeze),
                ms(disks_frozen),
                ms(resumed - paused - save - freeze - disks_frozen)
            )),
            None => lines.push(format!(
                "virtax-stand-in: captured {id} as {point} and kept it paused (pause {}, save {} of {state_size} bytes, memory frozen {}, disks frozen by virtax-worker storage {})",
                ms(paused),
                ms(save),
                ms(freeze),
                ms(disks_frozen)
            )),
        }
        lines.push(format!(
            "virtax-stand-in: {point} memory: {} layers: {}; {id} goes on in own layer {}",
            layers.len(),
            listed(&layers),
            frozen.own
        ));
        for layer in &layers {
            if let Present::Holds(bytes) = self.module()?.holds(layer)? {
                lines.push(format!(
                    "virtax-stand-in: memory layer {layer} holds {} of its own",
                    mib(bytes)
                ));
            }
        }
        lines.extend(self.disk_lines(&point_disks));
        lines.push(format!(
            "virtax-stand-in: ordered {point}'s state ({state_size} bytes) kept in the pool beside its memory, and {} memory layers saved into the pool: {}",
            unsaved.len(),
            listed(&unsaved)
        ));
        Ok(lines)
    }

    async fn ready(&self, point: &PointId) -> anyhow::Result<Lines> {
        let since = Instant::now();
        let layers = self.point_memory(point);
        self.cluster
            .until(
                SAVING,
                "the point to be in the pool",
                |order| match order {
                    Order::Save(layer) => layers.contains(layer),
                    Order::Keep { point: kept, .. } => kept == point,
                    _ => false,
                },
                |record| {
                    record
                        .points
                        .get(point)
                        .map(|found| record.is_ready(found))
                        .unwrap_or(true)
                        .then_some(())
                },
            )
            .await?;
        let (memory, disks) = self.cluster.read(|record| {
            let found = record.points.get(point);
            let memory: Vec<String> = found
                .into_iter()
                .flat_map(Point::layers)
                .filter_map(|layer| {
                    let held = record.memory.get(layer)?;
                    Some(format!("{layer} ({} segments)", held.segments.len()))
                })
                .collect();
            let disks: Vec<String> = found
                .into_iter()
                .flat_map(|found| &found.disks)
                .filter_map(|disk| record.volumes.get(&disk.volume))
                .flat_map(|volume| &volume.frozen)
                .filter_map(|layer| {
                    let held = record.layers.get(layer)?;
                    Some(format!("{layer} ({} segments)", held.segments.len()))
                })
                .collect();
            (memory, disks)
        });
        let mut lines = vec![format!(
            "virtax-stand-in: {point} is ready, all in the pool by virtax-worker storage (waited {}): its state; memory {}; disks {}",
            ms(since.elapsed()),
            memory.join(", "),
            disks.join(", ")
        )];
        lines.extend(self.give_up().await?);
        Ok(lines)
    }

    async fn bring(&self, layers: &[MemoryLayerName]) -> anyhow::Result<Lines> {
        let node = self.node().clone();
        let lacking: Vec<(MemoryLayerName, u64)> = self.cluster.read(|record| {
            layers
                .iter()
                .filter_map(|layer| {
                    let found = record.memory.get(layer);
                    match found {
                        Some(found) if found.here.contains(&node) => None,
                        Some(found) if found.whole => Some(Ok((layer.clone(), found.size))),
                        Some(_) => Some(Err(anyhow!(
                            "memory layer {layer} is neither here nor in the pool yet"
                        ))),
                        None => Some(Err(anyhow!("no such memory layer {layer}"))),
                    }
                })
                .collect::<anyhow::Result<_>>()
        })?;
        if lacking.is_empty() {
            return Ok(vec![format!(
                "virtax-stand-in: every memory layer is here already: {}",
                listed(layers)
            )]);
        }
        self.budget.spend(
            lacking.iter().map(|(_, size)| size).sum(),
            "bringing memory from the pool",
        )?;
        for (layer, size) in &lacking {
            self.module()?.receive(layer, *size)?;
        }
        let names: Vec<MemoryLayerName> = lacking.iter().map(|(layer, _)| layer.clone()).collect();
        let since = Instant::now();
        self.link.order(Order::Bring(names.clone()));
        self.cluster
            .until(
                BRINGING,
                "the storage server to bring the memory",
                |order| matches!(order, Order::Bring(brought) if brought.iter().any(|layer| names.contains(layer))),
                |record| {
                    names
                        .iter()
                        .all(|layer| {
                            record
                                .memory
                                .get(layer)
                                .is_some_and(|found| found.here.contains(&node))
                        })
                        .then_some(())
                },
            )
            .await?;
        let took = since.elapsed();
        let bytes: u64 = lacking.iter().map(|(_, size)| size).sum();
        let mut held = 0;
        for layer in &names {
            if let Present::Holds(own) = self.module()?.holds(layer)? {
                held += own;
            }
        }
        Ok(vec![format!(
            "virtax-stand-in: virtax-worker storage brought {} memory layers whole from the pool before the machine started, in {}: {} ({} of {} in the layers)",
            names.len(),
            ms(took),
            listed(&names),
            mib(held),
            mib(bytes)
        )])
    }

    async fn carry_on(&self, point: &PointId, id: MachineId) -> anyhow::Result<Lines> {
        let found = self.cluster.read(|record| {
            if record.machines.contains_key(&id) {
                bail!("machine {id} exists already");
            }
            record
                .points
                .get(point)
                .cloned()
                .ok_or_else(|| anyhow!("no such point {point}"))
        })?;
        let node = self.node().clone();
        let disks: Vec<Disk> = self.cluster.change(|record| {
            found
                .disks
                .iter()
                .map(|disk| {
                    let copy = VolumeName::from(format!("{id}.{}", disk.name));
                    record
                        .copied(&disk.volume, copy.clone())
                        .map_err(|refused| anyhow!("{refused}"))?;
                    if let Some(volume) = record.volumes.get_mut(&copy) {
                        volume.open = Some(node.clone());
                    }
                    Ok(Disk {
                        name: disk.name.clone(),
                        volume: copy,
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()
        })??;
        let mut lines = vec![format!(
            "virtax-stand-in: machine {id} from {point} (of {}, taken on {})",
            found.of, found.taken_on
        )];
        lines.extend(self.disk_lines(&disks));
        let (carried, fetched) = self.carried(point, &found).await?;
        lines.extend(fetched);
        lines.extend(self.resume_from(&id, &carried, disks).await?);
        Ok(lines)
    }

    async fn resume_from(
        &self,
        id: &MachineId,
        found: &Carried,
        disks: Vec<Disk>,
    ) -> anyhow::Result<Lines> {
        let node = self.node().clone();
        let sizes: u64 = self.cluster.read(|record| {
            disks
                .iter()
                .filter_map(|disk| record.volumes.get(&disk.volume))
                .map(|volume| volume.size)
                .sum()
        });
        self.budget
            .spend(sizes, "a machine's disks, read and pushed")?;
        self.warm(&disks);
        let mut lines = self.bring(&found.memory).await?;
        let own = self.cluster.change(Record::fresh_memory_layer)?;
        let region = self
            .module()?
            .create(found.shape.memory, &found.memory, &own)?;
        self.module()?.map(&region.name, &memory_name(id))?;
        lines.push(format!(
            "virtax-stand-in: machine {id}: region {} of {}, {} layers deep: {} < {}",
            region.name,
            mib(found.shape.memory),
            region.under.len() + 1,
            listed(&region.under),
            region.own
        ));
        self.cluster.change(|record| {
            record.machines.insert(
                id.clone(),
                Machine {
                    shape: found.shape.clone(),
                    disks: disks.clone(),
                    is: MachineIs::Running {
                        on: node.clone(),
                        region: region.name.clone(),
                        under: region.under.clone(),
                        own: region.own.clone(),
                    },
                },
            )
        })?;
        lines.push(self.warmed(&disks).await?);
        let started = self
            .start(id, &found.shape, &disks, Some(&found.state))
            .await?;
        let mut local = self.local.lock().await;
        let held = local.get_mut(id).context("the machine has no vmm")?;
        let answered = held.vmm.console.run("cat /proc/uptime", ANSWERING).await?;
        lines.push(format!(
            "virtax-stand-in: machine {id} carries on from the point, {BACKEND}: take {}, start {}, answered on its console {} after the take: uptime {}",
            ms(started.take),
            ms(started.start),
            ms(started.since.elapsed()),
            answered.last().map_or("", String::as_str)
        ));
        Ok(lines)
    }

    async fn hibernate(&self, id: &MachineId) -> anyhow::Result<Lines> {
        let point = PointId::from(format!("{id}.hibernated"));
        let mut lines = self
            .capture(id, point.clone(), Kept::ForTheMachineAlone)
            .await?;
        let since = Instant::now();
        let layers = self.point_memory(&point);
        self.cluster
            .until(
                SAVING,
                "the machine's memory and state to be in the pool",
                |order| match order {
                    Order::Save(layer) => layers.contains(layer),
                    Order::Keep { point: kept, .. } => *kept == point,
                    _ => false,
                },
                |record| {
                    record
                        .points
                        .get(&point)
                        .is_some_and(|found| {
                            found.kept
                                && found.layers().all(|layer| {
                                    record.memory.get(layer).is_some_and(|held| held.whole)
                                })
                        })
                        .then_some(())
                },
            )
            .await?;
        lines.push(format!(
            "virtax-stand-in: {id}'s memory and state are in the pool {} after the capture; it was held still all along",
            ms(since.elapsed())
        ));
        lines.extend(self.give_up_machine(id).await?);
        let disks = self.cluster.read(|record| {
            record
                .machines
                .get(id)
                .map(|found| found.disks.clone())
                .unwrap_or_default()
        });
        lines.extend(self.drop_volumes(&disks).await?);
        self.cluster.change(|record| {
            if let Some(found) = record.machines.get_mut(id) {
                for disk in &found.disks {
                    if let Some(volume) = record.volumes.get_mut(&disk.volume) {
                        volume.open = None;
                    }
                }
                found.is = MachineIs::Hibernated {
                    point: point.clone(),
                };
            }
        })?;
        lines.extend(self.give_up().await?);
        lines.push(format!(
            "virtax-stand-in: {id} is hibernated, kept as {point}"
        ));
        Ok(lines)
    }

    async fn wake(&self, id: &MachineId) -> anyhow::Result<Lines> {
        let node = self.node().clone();
        let (found, disks, point) = self.cluster.change(|record| {
            let machine = record
                .machines
                .get(id)
                .ok_or_else(|| anyhow!("no such machine {id}"))?;
            let MachineIs::Hibernated { point } = &machine.is else {
                bail!("{id} is not hibernated");
            };
            let found = record
                .points
                .get(point)
                .cloned()
                .ok_or_else(|| anyhow!("no such point {point}"))?;
            let (disks, point) = (machine.disks.clone(), point.clone());
            for disk in &disks {
                if let Some(volume) = record.volumes.get_mut(&disk.volume) {
                    volume.open = Some(node.clone());
                }
            }
            Ok((found, disks, point))
        })??;
        let mut lines = vec![format!(
            "virtax-stand-in: waking {id} from {point}, with its own disks"
        )];
        lines.extend(self.disk_lines(&disks));
        let (carried, fetched) = self.carried(&point, &found).await?;
        lines.extend(fetched);
        lines.extend(self.resume_from(id, &carried, disks).await?);
        self.cluster.change(|record| {
            if let Some(gone) = record.points.remove(&point) {
                for disk in gone.disks {
                    record.volumes.remove(&disk.volume);
                }
            }
        })?;
        self.cluster.here(|here| here.states.remove(&point));
        lines.push(format!("virtax-stand-in: {id} is awake; {point} is gone"));
        Ok(lines)
    }

    async fn give_up_machine(&self, id: &MachineId) -> anyhow::Result<Lines> {
        let mut lines = Vec::new();
        let given = self.local.lock().await.remove(id);
        if let Some(held) = given {
            let stopped = held
                .vmm
                .orders
                .clone()
                .stop(vmm::StopRequest { grace: None })
                .await;
            if let Err(status) = stopped {
                tracing::warn!(%id, %status, "the vmm did not stop the machine");
            }
            held.vmm.end().await?;
            held.tap.remove();
            lines.push(format!("virtax-stand-in: {id}'s vmm is stopped and gone"));
        }
        let region =
            self.cluster.read(
                |record| match record.machines.get(id).map(|found| &found.is) {
                    Some(MachineIs::Running { on, region, .. }) if on == self.node() => {
                        Some(region.clone())
                    }
                    _ => None,
                },
            );
        if let Some(region) = region {
            let since = Instant::now();
            let mut outcome = self.module()?.remove(&region)?;
            while outcome == Outcome::InUse && since.elapsed() < LETTING_GO {
                tokio::time::sleep(Duration::from_millis(50)).await;
                outcome = self.module()?.remove(&region)?;
            }
            lines.push(format!(
                "virtax-stand-in: region {region} given up: {outcome:?}"
            ));
            if outcome == Outcome::InUse {
                bail!("region {region} is still in use");
            }
        }
        Ok(lines)
    }

    async fn remove(&self, id: &MachineId) -> anyhow::Result<Lines> {
        let running_here = self.cluster.read(|record| {
            record.machines.get(id).and_then(|found| match &found.is {
                MachineIs::Running { on, .. } if on == self.node() => Some(found.disks.clone()),
                _ => None,
            })
        });
        let mut lines = self.give_up_machine(id).await?;
        if let Some(disks) = running_here {
            lines.extend(self.drop_volumes(&disks).await?);
        }
        self.cluster.change(|record| {
            if let Some(gone) = record.machines.remove(id) {
                for disk in &gone.disks {
                    if let Some(volume) = record.volumes.get_mut(&disk.volume) {
                        volume.open = None;
                    }
                }
                if let MachineIs::Hibernated { point } = gone.is
                    && let Some(kept) = record.points.remove(&point)
                {
                    for disk in kept.disks {
                        record.volumes.remove(&disk.volume);
                    }
                }
            }
        })?;
        lines.push(format!("virtax-stand-in: {id} is gone"));
        lines.extend(self.give_up().await?);
        Ok(lines)
    }

    async fn give_up(&self) -> anyhow::Result<Lines> {
        let node = self.node().clone();
        let forgettable: Vec<MemoryLayerName> = self.cluster.read(|record| {
            let used: BTreeSet<&MemoryLayerName> = record
                .machines
                .values()
                .filter_map(|found| match &found.is {
                    MachineIs::Running { on, under, .. } if *on == node => Some(under),
                    _ => None,
                })
                .flatten()
                .collect();
            record
                .memory
                .iter()
                .filter(|(layer, held)| {
                    held.here.contains(&node)
                        && !used.contains(layer)
                        && (held.whole || !record.in_points(layer))
                })
                .map(|(layer, _)| layer.clone())
                .collect()
        });
        let mut lines = Vec::new();
        for layer in forgettable {
            let outcome = self.module()?.forget(&layer)?;
            lines.push(format!(
                "virtax-stand-in: memory layer {layer} given up: {outcome:?}"
            ));
            if outcome != Outcome::InUse {
                self.cluster.change(|record| {
                    if let Some(held) = record.memory.get_mut(&layer) {
                        held.here.remove(&node);
                    }
                })?;
            }
        }
        Ok(lines)
    }

    async fn drop_local(&self) -> anyhow::Result<Lines> {
        let node = self.node().clone();
        let here: Vec<MachineId> = self.cluster.read(|record| {
            record
                .machines
                .iter()
                .filter(
                    |(_, found)| matches!(&found.is, MachineIs::Running { on, .. } if *on == node),
                )
                .map(|(id, _)| id.clone())
                .collect()
        });
        let mut lines = Vec::new();
        for id in here {
            lines.extend(self.remove(&id).await?);
        }
        lines.extend(self.give_up().await?);
        let left: Vec<MemoryLayerName> = self.cluster.read(|record| {
            record
                .memory
                .iter()
                .filter(|(_, held)| held.here.contains(&node))
                .map(|(layer, _)| layer.clone())
                .collect()
        });
        match left.is_empty() {
            true => lines.push(format!(
                "virtax-stand-in: {node} holds nothing local of the cluster's any more"
            )),
            false => bail!(
                "memory layers that are not in the pool yet stay: {}",
                listed(&left)
            ),
        }
        Ok(lines)
    }

    fn memory(&self, id: &MachineId) -> anyhow::Result<Lines> {
        let (region, mut layers) =
            self.cluster.read(
                |record| match record.machines.get(id).map(|found| &found.is) {
                    Some(MachineIs::Running {
                        on,
                        region,
                        under,
                        own,
                    }) if on == self.node() => {
                        let mut layers = under.clone();
                        layers.push(own.clone());
                        Ok((region.clone(), layers))
                    }
                    _ => Err(anyhow!("{id} does not run here")),
                },
            )?;
        let mut held = Vec::new();
        for layer in layers.drain(..) {
            let bytes = match self.module()?.holds(&layer)? {
                Present::Holds(bytes) => mib(bytes),
                Present::Absent => "absent".into(),
            };
            held.push(format!("{layer} ({bytes})"));
        }
        Ok(vec![format!(
            "virtax-stand-in: {id}'s memory is region {region}, {} layers deep, bottom to top: {}",
            held.len(),
            held.join(" < ")
        )])
    }

    fn module_left(&self) -> anyhow::Result<Lines> {
        let mut names: BTreeSet<MemoryLayerName> = self
            .cluster
            .read(|record| record.memory.keys().cloned().collect());
        names.extend((1..=256).map(|index| MemoryLayerName::from(format!("own-{index}"))));
        let mut held = Vec::new();
        for name in &names {
            if let Present::Holds(bytes) = self.module()?.holds(name)? {
                held.push(format!("{name} ({})", mib(bytes)));
            }
        }
        let mut regions = Vec::new();
        for index in 1..=256 {
            let region = RegionName::from(format!("region-{index}"));
            match self.module()?.remove(&region)? {
                Outcome::Missing => {}
                outcome => regions.push(format!("{region} ({outcome:?})")),
            }
        }
        Ok(vec![match (held.is_empty(), regions.is_empty()) {
            (true, true) => format!(
                "virtax-stand-in: nothing is left in the module: none of {} layer names and 256 region names",
                names.len()
            ),
            _ => format!(
                "virtax-stand-in: left in the module: layers {}; regions {}",
                held.join(", "),
                regions.join(", ")
            ),
        }])
    }

    async fn run(&self, id: &MachineId, command: &str) -> anyhow::Result<Lines> {
        let mut local = self.local.lock().await;
        let held = local
            .get_mut(id)
            .ok_or_else(|| anyhow!("{id} does not run here"))?;
        let output = held.vmm.console.run(command, BOOTING).await?;
        Ok(output
            .into_iter()
            .map(|line| format!("{id}: {line}"))
            .collect())
    }

    pub async fn end(&self) {
        let mut local = self.local.lock().await;
        for (id, held) in std::mem::take(&mut *local) {
            tracing::info!(%id, "ending a vmm left running");
            if let Err(error) = held.vmm.end().await {
                tracing::warn!("{error:#}");
            }
            held.tap.remove();
        }
    }
}

struct Carried {
    shape: Shape,
    state: Saved,
    memory: Vec<MemoryLayerName>,
}

struct Started {
    since: Instant,
    take: Duration,
    start: Duration,
}

fn status_failure(status: tonic::Status) -> anyhow::Error {
    anyhow!(
        "the vmm refused the machine: {} ({:?})",
        status.message(),
        status.code()
    )
}

pub fn show(record: &Record) -> Lines {
    let mut lines = Vec::new();
    for (name, volume) in &record.volumes {
        let chain: Vec<String> = volume
            .chain()
            .map(|layer| {
                match record
                    .layers
                    .get(layer)
                    .map(|found| (&found.is, found.segments.len()))
                {
                    Some((crate::record::LayerIs::Live { pushed }, segments)) => {
                        format!(
                            "{layer} (live, pushed {}, {segments} segments)",
                            mib(*pushed)
                        )
                    }
                    Some((crate::record::LayerIs::Frozen { whole }, segments)) => {
                        format!(
                            "{layer} (frozen, {}, {segments} segments)",
                            whole_word(*whole)
                        )
                    }
                    None => format!("{layer} (unknown)"),
                }
            })
            .collect();
        lines.push(format!(
            "volume {name}: {}, open on {}, {} deep: {}",
            mib(volume.size),
            volume
                .open
                .as_ref()
                .map_or("none".into(), ToString::to_string),
            volume.depth(),
            chain.join(" < ")
        ));
    }
    for (name, layer) in &record.memory {
        lines.push(format!(
            "memory layer {name}: {}, {}, {} segments, here on {}",
            mib(layer.size),
            whole_word(layer.whole),
            layer.segments.len(),
            layer
                .here
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    for (name, point) in &record.points {
        lines.push(format!(
            "point {name} of {} taken on {} ({:?}): {}, memory {}, state {}",
            point.of,
            point.taken_on,
            point.kept_for,
            match record.is_ready(point) {
                true => "ready",
                false => "not ready",
            },
            listed(&point.layers().cloned().collect::<Vec<_>>()),
            match point.kept {
                true => "kept in the pool",
                false => "not in the pool yet",
            }
        ));
    }
    for (name, found) in &record.machines {
        lines.push(format!("machine {name}: {:?}", found.is));
    }
    lines
}

fn whole_word(whole: bool) -> &'static str {
    match whole {
        true => "whole in the pool",
        false => "not whole in the pool",
    }
}
