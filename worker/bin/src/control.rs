use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

use crate::cluster::{Cluster, Local};
use crate::names::*;
use crate::state::{Boot, Disk, Kept, Machine, Net, Phase, Point, Shape, State, Wanted};

pub const AT: &str = "/run/virtax/worker/control.sock";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Request {
    Volume {
        volume: VolumeName,
        size: u64,
        over: Vec<LayerName>,
    },
    Make {
        volume: VolumeName,
        wanted: Wanted,
    },
    Create {
        machine: MachineId,
        shape: Shape,
        boot: Boot,
        disks: Vec<Disk>,
        /// What virtax's own init is told to begin with, for a machine that
        /// boots through it.
        #[serde(default)]
        begin: Option<Vec<u8>>,
    },
    Plug {
        machine: MachineId,
        disk: Disk,
        at: Option<String>,
    },
    Unplug {
        machine: MachineId,
        disk: BlockName,
    },
    PlugNet {
        machine: MachineId,
        net: Net,
    },
    UnplugNet {
        machine: MachineId,
        net: NetName,
    },
    Want {
        machine: MachineId,
        phase: Phase,
    },
    Capture {
        machine: MachineId,
        point: PointId,
    },
    CarryOn {
        point: PointId,
        machine: MachineId,
    },
    Remove {
        machine: MachineId,
    },
    Wait {
        on: Awaited,
        seconds: u64,
    },
    Show,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Awaited {
    Phase { machine: MachineId, phase: Phase },
    Ready { point: PointId },
    Gone { machine: MachineId },
    Made { volume: VolumeName },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Done(Vec<String>),
    Failed(String),
}

pub async fn ask(at: &Path, request: &Request) -> anyhow::Result<Answer> {
    let stream = UnixStream::connect(at)
        .await
        .with_context(|| format!("no worker listens on {}", at.display()))?;
    let (reading, mut writing) = stream.into_split();
    let mut line = serde_json::to_vec(request)?;
    line.push(b'\n');
    writing.write_all(&line).await?;
    let mut answer = String::new();
    BufReader::new(reading).read_line(&mut answer).await?;
    serde_json::from_str(&answer).context("the worker answered nothing readable")
}

pub async fn serve(local: Arc<Local>, at: PathBuf, stop: CancellationToken) -> anyhow::Result<()> {
    if let Some(directory) = at.parent() {
        std::fs::create_dir_all(directory)?;
    }
    let _ = std::fs::remove_file(&at);
    let listener =
        UnixListener::bind(&at).with_context(|| format!("cannot listen on {}", at.display()))?;
    tracing::info!(at = %at.display(), "the stand-in cluster's control listens");
    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => accepted?.0,
            () = stop.cancelled() => break,
        };
        let local = local.clone();
        tokio::spawn(async move {
            let (reading, mut writing) = stream.into_split();
            let mut line = String::new();
            if BufReader::new(reading).read_line(&mut line).await.is_err() {
                return;
            }
            let answer = match serde_json::from_str::<Request>(&line) {
                Ok(request) => {
                    tracing::info!(?request, "asked");
                    match answer(&local, request).await {
                        Ok(lines) => Answer::Done(lines),
                        Err(error) => Answer::Failed(format!("{error:#}")),
                    }
                }
                Err(error) => Answer::Failed(format!("an unreadable request: {error}")),
            };
            let Ok(mut line) = serde_json::to_vec(&answer) else {
                return;
            };
            line.push(b'\n');
            let _ = writing.write_all(&line).await;
        });
    }
    let _ = std::fs::remove_file(&at);
    Ok(())
}

pub(crate) async fn answer(local: &Local, request: Request) -> anyhow::Result<Vec<String>> {
    let node = local.node().clone();
    match request {
        Request::Volume { volume, size, over } => {
            let live = local.change(|state| state.add_volume(volume.clone(), size, &over))??;
            Ok(vec![format!("volume {volume} with live layer {live}")])
        }
        Request::Make { volume, wanted } => {
            local.change(|state| state.make(volume.clone(), wanted, node))??;
            Ok(vec![format!("volume {volume} is being made")])
        }
        Request::Create {
            machine,
            shape,
            boot,
            disks,
            begin,
        } => {
            local.change(|state| {
                if state.machines.contains_key(&machine) {
                    bail!("machine {machine} exists already");
                }
                for disk in &disks {
                    let volume = state
                        .volumes
                        .get(&disk.volume)
                        .ok_or_else(|| anyhow!("no such volume {}", disk.volume))?;
                    if volume.live.is_none() {
                        bail!(
                            "{} is frozen: no machine can have it as a block",
                            disk.volume
                        );
                    }
                    if in_use(state, &disk.volume) {
                        bail!("{} is a block of another machine", disk.volume);
                    }
                }
                state.machines.insert(
                    machine.clone(),
                    Machine {
                        interrupt_controller: crate::state::InterruptController::GicV3,
                        most: None,
                        shape,
                        boot,
                        disks,
                        on: Some(node),
                        phase: Phase::Stopped,
                        wanted: Phase::Running,
                        from: None,
                        regions: Vec::new(),
                        moving: None,
                        gently: None,
                        held_still_at_most: None,
                        arriving: None,
                        begin,
                    },
                );
                Ok(())
            })??;
            Ok(vec![format!("machine {machine} is wanted running")])
        }
        Request::Plug { machine, disk, at } => {
            local.change(|state| {
                let volume = state
                    .volumes
                    .get(&disk.volume)
                    .ok_or_else(|| anyhow!("no such volume {}", disk.volume))?;
                if volume.live.is_none() {
                    bail!(
                        "{} is frozen: no machine can have it as a block",
                        disk.volume
                    );
                }
                if in_use(state, &disk.volume) {
                    bail!("{} is a block of a machine", disk.volume);
                }
                let found = state
                    .machines
                    .get_mut(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?;
                if found.disks.iter().any(|had| had.name == disk.name) {
                    bail!("machine {machine} has a block named {} already", disk.name);
                }
                if let Some(at) = &at {
                    found.begin = Some(mounted(found.begin.as_deref(), |mounts| {
                        mounts.push(virtax_init_proto::init::Mount {
                            block: disk.name.0.clone(),
                            at: at.clone(),
                        });
                    })?);
                }
                found.disks.push(disk.clone());
                Ok(())
            })??;
            Ok(vec![match &at {
                Some(at) => format!("{} is wanted in {machine} at {at}", disk.volume),
                None => format!("{} is wanted in {machine}", disk.volume),
            }])
        }
        Request::Unplug { machine, disk } => {
            local.change(|state| {
                let found = state
                    .machines
                    .get_mut(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?;
                let Some(at) = found.disks.iter().position(|had| had.name == disk) else {
                    bail!("machine {machine} has no block named {disk}");
                };
                if at == 0 {
                    bail!("{disk} is the machine's boot disk");
                }
                found.disks.remove(at);
                if found.begin.is_some() {
                    found.begin = Some(mounted(found.begin.as_deref(), |mounts| {
                        mounts.retain(|mount| mount.block != disk.0);
                    })?);
                }
                Ok(())
            })??;
            Ok(vec![format!("{disk} is wanted out of {machine}")])
        }
        Request::PlugNet { machine, net } => {
            local.change(|state| {
                let found = state
                    .machines
                    .get_mut(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?;
                if found.shape.nets.iter().any(|had| had.name == net.name) {
                    bail!("machine {machine} has a net named {} already", net.name);
                }
                found.shape.nets.push(net.clone());
                Ok(())
            })??;
            Ok(vec![format!(
                "net {} ({}) is wanted in {machine}",
                net.name, net.address
            )])
        }
        Request::UnplugNet { machine, net } => {
            local.change(|state| {
                let found = state
                    .machines
                    .get_mut(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?;
                let before = found.shape.nets.len();
                found.shape.nets.retain(|had| had.name != net);
                if found.shape.nets.len() == before {
                    bail!("machine {machine} has no net named {net}");
                }
                Ok(())
            })??;
            Ok(vec![format!("net {net} is wanted out of {machine}")])
        }
        Request::Want { machine, phase } => {
            let point = local.change(|state| {
                let found = state
                    .machines
                    .get(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?
                    .clone();
                let mut point = None;
                match (found.phase, phase) {
                    (Phase::Hibernated, Phase::Hibernated) => {}
                    (Phase::Hibernated, _) => {}
                    (_, Phase::Hibernated)
                        if !state.points.values().any(|point| {
                            point.of == machine && point.kept == Kept::ForTheMachineAlone
                        }) =>
                    {
                        let id = fresh_point(state, &machine, "hibernated");
                        state.points.insert(
                            id.clone(),
                            Point {
                                of: machine.clone(),
                                kept: Kept::ForTheMachineAlone,
                                shape: found.shape.clone(),
                                boot: found.boot.clone(),
                                taken: None,
                                kept_in_pool: false,
                                segments: Vec::new(),
                                disks: Vec::new(),
                                ready: false,
                                failed: false,
                            },
                        );
                        point = Some(id);
                    }
                    _ => {}
                }
                if let Some(wanted) = state.machines.get_mut(&machine) {
                    wanted.wanted = phase;
                    if phase == Phase::Stopped {
                        wanted.arriving = None;
                    }
                    if wanted.on.is_none() {
                        wanted.on = Some(node.clone());
                    }
                }
                anyhow::Ok(point)
            })??;
            Ok(vec![match point {
                Some(point) => format!("machine {machine} is wanted {phase}, kept as {point}"),
                None => format!("machine {machine} is wanted {phase}"),
            }])
        }
        Request::Capture { machine, point } => {
            local.change(|state| {
                if state.points.contains_key(&point) {
                    bail!("point {point} exists already");
                }
                let found = state
                    .machines
                    .get(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?;
                state.points.insert(
                    point.clone(),
                    Point {
                        of: machine.clone(),
                        kept: Kept::ForCallers,
                        shape: found.shape.clone(),
                        boot: found.boot.clone(),
                        taken: None,
                        kept_in_pool: false,
                        segments: Vec::new(),
                        disks: Vec::new(),
                        ready: false,
                        failed: false,
                    },
                );
                Ok(())
            })??;
            Ok(vec![format!("point {point} of {machine} is wanted")])
        }
        Request::CarryOn { point, machine } => {
            local.change(|state| {
                if state.machines.contains_key(&machine) {
                    bail!("machine {machine} exists already");
                }
                let found = state
                    .points
                    .get(&point)
                    .cloned()
                    .ok_or_else(|| anyhow!("no such point {point}"))?;
                let taken = found
                    .taken
                    .clone()
                    .ok_or_else(|| anyhow!("point {point} is not taken yet"))?;
                let begin = state
                    .machines
                    .get(&found.of)
                    .and_then(|of| of.begin.as_deref())
                    .map(|begin| named(begin, &machine))
                    .transpose()?;
                let mut disks = Vec::new();
                for disk in &taken.disks {
                    let copy = VolumeName::from(format!("{machine}.{}", disk.name));
                    state.copied(&disk.volume, copy.clone())?;
                    disks.push(Disk {
                        name: disk.name.clone(),
                        volume: copy,
                    });
                }
                state.machines.insert(
                    machine.clone(),
                    Machine {
                        interrupt_controller: crate::state::InterruptController::GicV3,
                        most: None,
                        shape: found.shape,
                        boot: found.boot,
                        disks,
                        on: Some(node),
                        phase: Phase::Stopped,
                        wanted: Phase::Running,
                        from: Some(point.clone()),
                        regions: Vec::new(),
                        moving: None,
                        gently: None,
                        held_still_at_most: None,
                        arriving: None,
                        begin,
                    },
                );
                anyhow::Ok(())
            })??;
            Ok(vec![format!("machine {machine} carries on from {point}")])
        }
        Request::Remove { machine } => {
            local.change(|state| {
                let gone = state
                    .machines
                    .remove(&machine)
                    .ok_or_else(|| anyhow!("no such machine {machine}"))?;
                for disk in &gone.disks {
                    if let Some(volume) = state.volumes.get_mut(&disk.volume) {
                        volume.open = None;
                    }
                }
                let kept: Vec<PointId> = state
                    .points
                    .iter()
                    .filter(|(_, point)| {
                        point.of == machine && point.kept == Kept::ForTheMachineAlone
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in kept {
                    if let Some(point) = state.points.remove(&id) {
                        for disk in point.taken.into_iter().flat_map(|taken| taken.disks) {
                            state.volumes.remove(&disk.volume);
                        }
                    }
                }
                anyhow::Ok(())
            })??;
            Ok(vec![format!("machine {machine} is removed")])
        }
        Request::Wait { on, seconds } => {
            let mut changes = local.changes();
            let waiting = async {
                loop {
                    changes.mark_unchanged();
                    let state = local.state();
                    if let Some(line) = reached(&state, &on) {
                        return line;
                    }
                    if changes.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            };
            match tokio::time::timeout(Duration::from_secs(seconds), waiting).await {
                Ok(line) => Ok(vec![line]),
                Err(_) => bail!("waited {seconds} s for {on:?}"),
            }
        }
        Request::Show => {
            let mut lines = show(&local.state());
            if let Some(usage) = local.latest_usage() {
                lines.push(format!(
                    "usage: load {:.2}, cpu {:.2}, memory {:.2}",
                    usage.load, usage.cpu, usage.memory
                ));
            }
            Ok(lines)
        }
    }
}

/// `begin` with its mounts changed by `change`: what init is told anew.
fn mounted(
    begin: Option<&[u8]>,
    change: impl FnOnce(&mut Vec<virtax_init_proto::init::Mount>),
) -> anyhow::Result<Vec<u8>> {
    use prost::Message;
    let Some(begin) = begin else {
        bail!("the machine does not boot through virtax's own init: nothing would mount it");
    };
    let mut told = virtax_init_proto::init::BeginRequest::decode(begin)
        .context("what init is told is no BeginRequest")?;
    change(&mut told.mounts);
    Ok(told.encode_to_vec())
}

/// `begin`, of the machine a point was taken from, told to the machine
/// `machine` carried on from it: init keeps mounting its disks and taking its
/// nets as they change.
fn named(begin: &[u8], machine: &MachineId) -> anyhow::Result<Vec<u8>> {
    use prost::Message;
    let mut told = virtax_init_proto::init::BeginRequest::decode(begin)
        .context("what init is told is no BeginRequest")?;
    told.machine = machine.0.clone();
    Ok(told.encode_to_vec())
}

fn in_use(state: &State, volume: &VolumeName) -> bool {
    state
        .machines
        .values()
        .any(|machine| machine.disks.iter().any(|disk| disk.volume == *volume))
}

fn fresh_point(state: &mut State, machine: &MachineId, what: &str) -> PointId {
    state.counter += 1;
    PointId::from(format!("{machine}.{what}.{}", state.counter))
}

fn reached(state: &State, on: &Awaited) -> Option<String> {
    match on {
        Awaited::Phase { machine, phase } => state
            .machines
            .get(machine)
            .filter(|found| found.phase == *phase)
            .map(|_| format!("machine {machine} is {phase}")),
        Awaited::Ready { point } => state
            .points
            .get(point)
            .filter(|found| found.ready)
            .map(|_| format!("point {point} is ready")),
        Awaited::Gone { machine } => {
            (!state.machines.contains_key(machine)).then(|| format!("machine {machine} is gone"))
        }
        Awaited::Made { volume } => {
            match (state.volumes.contains_key(volume), state.failed.get(volume)) {
                (true, _) => Some(format!("volume {volume} is made")),
                (false, Some(why)) => Some(format!("volume {volume} could not be made: {why}")),
                (false, None) => None,
            }
        }
    }
}

pub fn show(state: &State) -> Vec<String> {
    let mut lines = Vec::new();
    for (name, volume) in &state.volumes {
        let chain: Vec<String> = volume
            .chain()
            .map(|layer| match state.layers.get(layer) {
                Some(found) if found.is_whole() => format!("{layer} (whole)"),
                Some(_) => format!("{layer}"),
                None => format!("{layer} (unknown)"),
            })
            .collect();
        lines.push(format!(
            "volume {name}: {} MiB, open on {}, chain {}",
            volume.size >> 20,
            volume
                .open
                .as_ref()
                .map_or("none".into(), ToString::to_string),
            chain.join(" < ")
        ));
    }
    for (name, making) in &state.making {
        lines.push(format!(
            "volume {name}: being made on {}: {:?}",
            making.on, making.step
        ));
    }
    for (name, why) in &state.failed {
        lines.push(format!("volume {name}: could not be made: {why}"));
    }
    for (name, layer) in &state.memory {
        lines.push(format!(
            "memory layer {name}: {} MiB, {}, {} segments, here on {}",
            layer.size >> 20,
            match layer.whole {
                true => "whole",
                false => "not whole",
            },
            layer.segments.len(),
            layer
                .here
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    for (name, point) in &state.points {
        lines.push(format!(
            "point {name} of {} ({:?}): {}, {}, memory {}",
            point.of,
            point.kept,
            match &point.taken {
                Some(taken) => format!("taken on {}", taken.on),
                None => "not taken".into(),
            },
            match point.ready {
                true => "ready",
                false => "not ready",
            },
            point
                .memory()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" < ")
        ));
    }
    for (name, machine) in &state.machines {
        lines.push(format!(
            "machine {name}: {} (wanted {}) on {}, memory {}",
            machine.phase,
            machine.wanted,
            machine
                .on
                .as_ref()
                .map_or("none".into(), ToString::to_string),
            machine
                .regions
                .iter()
                .map(|region| {
                    region
                        .layers
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(" < ")
                })
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    lines
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use virtax_init_proto::init::{BeginRequest, Mount};

    use super::*;

    #[test]
    fn a_machine_carried_on_is_told_its_own_name_and_keeps_the_mounts() {
        let begin = BeginRequest {
            machine: "m2".to_owned(),
            mounts: vec![Mount {
                block: "data".to_owned(),
                at: "/data".to_owned(),
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let told = BeginRequest::decode(named(&begin, &MachineId::from("m4")).unwrap().as_slice())
            .unwrap();
        assert_eq!(told.machine, "m4");
        assert_eq!(told.mounts.len(), 1);
        assert_eq!(
            (told.mounts[0].block.as_str(), told.mounts[0].at.as_str()),
            ("data", "/data")
        );
    }
}
