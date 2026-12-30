//! The proof of a cluster of mixed hosts, through the control API, in two
//! roles. worker/try/mixed runs it against a control node with stand-in
//! workers, or against a real cluster.
//!
//!   drive API WORKER_X86 WORKER_ARM   every step of the proof at the rules
//!                                     the cluster applies, checked; "ok:"
//!                                     lines, then PASS, or "FAIL:" and exit 1
//!   join API NAME AT                  makes the worker NAME, reached at AT, a
//!                                     member, once it has said its build
//!   stand-in CONTROL NAME AT ARCH TO  a worker of ARCH (x86-64 or arm64) as
//!                                     far as the cluster sees one: it says
//!                                     its usage, its build applying rules
//!                                     5 to TO and, while the cluster is
//!                                     below rules 8 and it is arm64, that
//!                                     it is held up; the disks it is asked
//!                                     to make are told ready (when NAME is
//!                                     the one MAKER names), and each
//!                                     machine placed on it is told running
//!
//! Both read the operator's API key from VIRTAX_API_KEY; the stand-in reads
//! the node key from VIRTAX_NODE_KEY.

#![allow(clippy::print_stdout, reason = "a tool that says each step as it goes")]

use std::time::Duration;

use tonic::transport::Channel;
use virtax_cluster::proof::{Carry, NodeProof};
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{self as cluster, change::Change};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::{PORT, cluster as api, disk, machine};
use virtax_machine::proto::{self as model, Architecture};

type Failed = Box<dyn std::error::Error>;

const PATIENCE: Duration = Duration::from_secs(60);
const ARM_HELD: &str = "this worker is arm64, and takes machines once the cluster applies rules 8";

fn channel(at: &str, port: u16) -> Result<Channel, Failed> {
    Ok(virtax_program::tcp_channel(at, port)?)
}

fn proof() -> Result<Proof, Failed> {
    let key = std::env::var("VIRTAX_API_KEY").map_err(|_| "VIRTAX_API_KEY is not set")?;
    Proof::new(&key).map_err(|_| "the API key cannot be sent".into())
}

fn architecture(word: &str) -> Result<Architecture, Failed> {
    match word {
        "x86-64" => Ok(Architecture::X8664),
        "arm64" => Ok(Architecture::Arm64),
        other => Err(format!("{other} is not x86-64 or arm64").into()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let ran = match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["drive", at, x86, arm] => drive(at, x86, arm).await,
        ["join", at, name, address] => join(at, name, address).await,
        ["raised", at, machine, on] => raised(at, machine, on).await,
        ["gic", at, v3, v2, both] => gic(at, v3, v2, both).await,
        ["stand-in", control, name, at, arch, to] => stand_in(control, name, at, arch, to).await,
        _ => Err(
            "mixed drive API WORKER_X86 WORKER_ARM | mixed stand-in CONTROL NAME AT ARCH TO".into(),
        ),
    };
    if let Err(failed) = ran {
        println!("FAIL: {failed}");
        std::process::exit(1);
    }
}

/// Joins the worker `name`, asking again until it has said its build.
async fn join(at: &str, name: &str, address: &str) -> Result<(), Failed> {
    let mut cluster = ClusterClient::with_interceptor(channel(at, PORT)?, proof()?);
    until(&format!("{name} to join"), || {
        let mut cluster = cluster.clone();
        async move {
            cluster
                .join(api::JoinRequest {
                    node: Some(cluster::Learner {
                        kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                            name: String::from(name),
                            at: String::from(address),
                        })),
                    }),
                    applies: None,
                })
                .await
                .ok()
        }
    })
    .await?;
    let _ = &mut cluster;
    ok(&format!("{name} joined"));
    Ok(())
}

// The stand-in worker.

async fn stand_in(control: &str, name: &str, at: &str, arch: &str, to: &str) -> Result<(), Failed> {
    // GIC says which interrupt controllers an arm64 stand-in gives: v2 a
    // GICv2 alone, both a GICv3 and a GICv2; a GICv3 alone, said as nothing,
    // when not set.
    let v3 = model::InterruptController::GicV3 as i32;
    let v2 = model::InterruptController::GicV2 as i32;
    let has = model::Has {
        architecture: architecture(arch)? as i32,
        interrupt_controllers: match std::env::var("GIC").as_deref() {
            Ok("v2") => vec![v2],
            Ok("both") => vec![v3, v2],
            _ => Vec::new(),
        },
    };
    let to: u32 = to.parse()?;
    let key: virtax_cluster::configuration::NodeKey =
        toml::Value::String(std::env::var("VIRTAX_NODE_KEY")?).try_into()?;
    let carry: Carry = NodeProof::new(Some(&key))?.carry();
    let mut nodes =
        NodesClient::with_interceptor(channel(control, virtax_cluster::ports::NODES)?, carry);
    let api = channel(control, PORT)?;
    let proof = proof()?;
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
    let mut machines = MachineClient::with_interceptor(api, proof);
    let maker = std::env::var("MAKER").is_ok_and(|maker| maker == name);
    // The x86-64 stand-in has four times the room, so that a placement by
    // room alone would choose it: only the architecture keeps an arm64
    // machine off it.
    let room: (u32, u64) = match has.architecture == Architecture::Arm64 as i32 {
        true => (8, 16 << 30),
        false => (32, 64 << 30),
    };
    loop {
        let rules = cluster
            .version(api::VersionRequest {})
            .await
            .map(|answer| answer.into_inner().rules)
            .unwrap_or(0);
        let held = (has.architecture == Architecture::Arm64 as i32 && rules < 8)
            .then(|| String::from(ARM_HELD));
        let _ = nodes
            .usage(cluster::UsageRequest {
                from: String::from(name),
                usage: Some(cluster::Usage {
                    has: Some(has.clone()),
                    cpus: room.0,
                    memory_total: room.1,
                    memory_in_use: Some(1 << 30),
                    ..Default::default()
                }),
                build: format!("stand-in-{to}"),
                held,
                applies: Some(cluster::Applies { from: 5, to }),
            })
            .await;
        if maker && let Ok(listed) = disks.list(disk::ListRequest::default()).await {
            for one in listed
                .into_inner()
                .disks
                .into_iter()
                .filter(|one| !one.ready && one.failed.is_none())
            {
                report(
                    &mut nodes,
                    name,
                    cluster::reported::Reported::Ready(cluster::ReadyDisk {
                        layer: String::new(),
                        disk: one.id,
                        size: 1 << 30,
                        says: Some(model::ImageSays {
                            image: String::from("stand-in"),
                            command: vec![String::from("/bin/sh")],
                            ..Default::default()
                        }),
                    }),
                )
                .await;
            }
        }
        if let Ok(listed) = machines
            .list(machine::ListRequest {
                on: Some(String::from(name)),
                ..Default::default()
            })
            .await
        {
            for one in listed.into_inner().machines {
                let wanted = one.wanted();
                let to = match (wanted, one.phase()) {
                    (model::Phase::Running, phase) if phase != model::Phase::Running => {
                        model::Phase::Running
                    }
                    (model::Phase::Stopped, model::Phase::Running) => model::Phase::Stopped,
                    (model::Phase::Hibernated, model::Phase::Running | model::Phase::Paused) => {
                        model::Phase::Hibernated
                    }
                    _ => continue,
                };
                report(
                    &mut nodes,
                    name,
                    cluster::reported::Reported::Transition(cluster::Transition {
                        machine: one.id,
                        to: to as i32,
                        on: String::from(name),
                    }),
                )
                .await;
            }
        }
        let _ = at;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn report(
    nodes: &mut NodesClient<tonic::service::interceptor::InterceptedService<Channel, Carry>>,
    name: &str,
    reported: cluster::reported::Reported,
) {
    let _ = nodes
        .propose(cluster::ProposeRequest {
            from: String::from(name),
            change: Some(cluster::Change {
                change: Some(Change::Reported(cluster::Reported {
                    reported: Some(reported),
                    ..Default::default()
                })),
            }),
            trace: None,
        })
        .await;
}

// The driver.

struct Driving {
    cluster: Cluster,
    disks: DiskClient<tonic::service::interceptor::InterceptedService<Channel, Proof>>,
    machines: MachineClient<tonic::service::interceptor::InterceptedService<Channel, Proof>>,
}

fn ok(said: &str) {
    println!("ok: {said}");
}

/// The detail of a refusal, read as `M`, when it is of `name`.
fn detail<M: prost::Message + Default>(status: &tonic::Status, name: &str) -> Option<M> {
    virtax_program::failure_detail::<M>(status, name)
}

async fn until<T, F, Fut>(what: &str, mut look: F) -> Result<T, Failed>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let started = std::time::Instant::now();
    loop {
        if let Some(found) = look().await {
            return Ok(found);
        }
        if started.elapsed() > PATIENCE {
            return Err(format!("{what}: not in {} s", PATIENCE.as_secs()).into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn oci(disk: &str) -> model::Start {
    model::Start {
        from: Some(model::start::From::Oci(Box::new(model::FromOci {
            interrupt_controller: None,
            disk: String::from(disk),
            size: Some(model::Size {
                cpus: 1,
                memory: 1 << 28,
                most: None,
            }),
            inside: None,
        }))),
    }
}

type Cluster = ClusterClient<tonic::service::interceptor::InterceptedService<Channel, Proof>>;

/// One member as the cluster answers it.
async fn member(mut cluster: Cluster, name: String) -> Option<cluster::Member> {
    match cluster
        .node(api::NodeRequest { node: name })
        .await
        .ok()?
        .into_inner()
        .node?
    {
        api::node_answer::Node::Member(member) => Some(member),
        api::node_answer::Node::Control(_) => None,
    }
}

impl Driving {
    async fn rules(&mut self) -> Result<u32, Failed> {
        Ok(self
            .cluster
            .version(api::VersionRequest {})
            .await?
            .into_inner()
            .rules)
    }

    async fn image_disk(
        &mut self,
        architecture: Option<Architecture>,
    ) -> Result<model::Disk, Failed> {
        let made = self
            .disks
            .from_image(disk::FromImageRequest {
                image: String::from("registry.example/mixed:1"),
                architecture: architecture.map(|one| one as i32),
                ..Default::default()
            })
            .await?
            .into_inner();
        self.ready(made.id).await
    }

    async fn ready(&mut self, id: String) -> Result<model::Disk, Failed> {
        let disks = &mut self.disks;
        until(&format!("disk {id} ready"), || {
            let mut disks = disks.clone();
            let id = id.clone();
            async move {
                let disk = disks
                    .get(disk::GetRequest { disk: id })
                    .await
                    .ok()?
                    .into_inner();
                disk.ready.then_some(disk)
            }
        })
        .await
    }

    async fn running(&mut self, disk: &str, on: Option<&str>) -> Result<cluster::Placed, Status> {
        self.machines
            .create(machine::CreateRequest {
                start: Some(oci(disk)),
                on: on.map(String::from),
                ..Default::default()
            })
            .await
            .map(tonic::Response::into_inner)
    }

    async fn with_controller(
        &mut self,
        disk: &str,
        on: Option<&str>,
        controller: Option<model::InterruptController>,
        cpus: u32,
    ) -> Result<cluster::Placed, Status> {
        let mut start = oci(disk);
        if let Some(model::start::From::Oci(oci)) = start.from.as_mut() {
            oci.interrupt_controller = controller.map(|one| one as i32);
            if let Some(size) = oci.size.as_mut() {
                size.cpus = cpus;
            }
        }
        self.machines
            .create(machine::CreateRequest {
                start: Some(start),
                on: on.map(String::from),
                ..Default::default()
            })
            .await
            .map(tonic::Response::into_inner)
    }

    async fn runs(&mut self, id: &str) -> Result<cluster::Placed, Failed> {
        let machines = &mut self.machines;
        until(&format!("machine {id} running"), || {
            let mut machines = machines.clone();
            let id = String::from(id);
            async move {
                let one = machines
                    .get(machine::GetRequest { machine: id })
                    .await
                    .ok()?
                    .into_inner();
                (one.phase() == model::Phase::Running).then_some(one)
            }
        })
        .await
    }
}

type Status = tonic::Status;

fn no_room(status: &Status) -> Result<model::NoRoom, Failed> {
    detail::<model::NoRoom>(status, "virtax.machine.NoRoom")
        .ok_or_else(|| format!("not NoRoom: {status:?}").into())
}

async fn drive(at: &str, x86: &str, arm: &str) -> Result<(), Failed> {
    let api = channel(at, PORT)?;
    let proof = proof()?;
    let mut driving = Driving {
        cluster: ClusterClient::with_interceptor(api.clone(), proof.clone()),
        disks: DiskClient::with_interceptor(api.clone(), proof.clone()),
        machines: MachineClient::with_interceptor(api, proof),
    };
    let rules = driving.rules().await?;
    ok(&format!("the cluster applies rules {rules}"));
    match rules {
        7 => at_seven(&mut driving, x86, arm).await?,
        8.. => at_eight(&mut driving, x86, arm).await?,
        other => {
            return Err(format!("the proof needs rules 7 or 8, the cluster is at {other}").into());
        }
    }
    println!("PASS");
    Ok(())
}

/// The interrupt controller, with three arm64 workers: `v3` gives a GICv3
/// alone, `v2` a GICv2 alone, `both` both. A machine whose caller says none
/// has a GICv3 while a worker gives one; one said to have a GICv2 goes only
/// where a GICv2 is given, moves between such workers and never to a GICv3
/// alone; and one of more than 8 processors with a GICv2, or an interrupt
/// controller said for an x86-64 machine, is refused.
async fn gic(at: &str, v3: &str, v2: &str, both: &str) -> Result<(), Failed> {
    use model::InterruptController::{GicV2, GicV3};
    let api = channel(at, PORT)?;
    let proof = proof()?;
    let mut driving = Driving {
        cluster: ClusterClient::with_interceptor(api.clone(), proof.clone()),
        disks: DiskClient::with_interceptor(api.clone(), proof.clone()),
        machines: MachineClient::with_interceptor(api, proof),
    };
    for (name, gives) in [
        (v2, vec![GicV2 as i32]),
        (both, vec![GicV3 as i32, GicV2 as i32]),
    ] {
        let cluster = &driving.cluster;
        until(&format!("{name} to say it gives {gives:?}"), || {
            let cluster = cluster.clone();
            let gives = gives.clone();
            async move {
                let member = member(cluster, String::from(name)).await?;
                (member.has?.interrupt_controllers == gives && member.held.is_none()).then_some(())
            }
        })
        .await?;
    }
    ok(&format!("{v2} gives a gic-v2 alone and {both} gives both"));

    let disk = driving.image_disk(Some(Architecture::Arm64)).await?;
    let default = driving.running(&disk.id, None).await?;
    let default = driving.runs(&default.id).await?;
    let said = default.needs.and_then(|needs| needs.interrupt_controller);
    if said != Some(GicV3 as i32) || default.on.as_deref() == Some(v2) {
        return Err(format!("a machine said nothing of: {said:?} on {:?}", default.on).into());
    }
    ok(&format!(
        "a machine whose caller says none has a gic-v3 and runs on {}",
        default.on.as_deref().unwrap_or("?")
    ));

    let disk = driving.image_disk(Some(Architecture::Arm64)).await?;
    let named = driving
        .with_controller(&disk.id, Some(v3), Some(GicV2), 1)
        .await
        .err()
        .ok_or("a machine with a gic-v2 was taken by a worker of a gic-v3 alone")?;
    let why = no_room(&named)?.why.unwrap_or_default();
    if why != format!("{v3} gives gic-v3 and the machine needs gic-v2") {
        return Err(format!("named on {v3}: {why}").into());
    }
    ok(&format!("a gic-v2 machine named on {v3}: {why}"));

    let big = driving
        .with_controller(&disk.id, None, Some(GicV2), 9)
        .await
        .err()
        .ok_or("a machine with a gic-v2 and 9 processors was made")?;
    if detail::<model::GicV2Processors>(&big, "virtax.machine.GicV2Processors").map(|it| it.cpus)
        != Some(9)
    {
        return Err(format!("9 processors with a gic-v2: {big:?}").into());
    }
    ok(&format!("9 processors with a gic-v2: {}", big.message()));

    let x86_disk = driving.image_disk(None).await?;
    let x86 = driving
        .with_controller(&x86_disk.id, None, Some(GicV3), 1)
        .await
        .err()
        .ok_or("an x86-64 machine was made with an interrupt controller")?;
    if detail::<model::NoInterruptControllerThere>(
        &x86,
        "virtax.machine.NoInterruptControllerThere",
    )
    .is_none()
    {
        return Err(format!("an interrupt controller for x86-64: {x86:?}").into());
    }
    ok(&format!(
        "an interrupt controller said for x86-64: {}",
        x86.message()
    ));

    let placed = driving
        .with_controller(&disk.id, Some(v2), Some(GicV2), 2)
        .await?;
    let runs = driving.runs(&placed.id).await?;
    if runs.on.as_deref() != Some(v2) {
        return Err(format!("the gic-v2 machine runs on {:?}", runs.on).into());
    }
    ok(&format!("machine {} with a gic-v2 runs on {v2}", runs.id));

    let data = driving.image_disk(Some(Architecture::Arm64)).await?;
    let plugged = driving
        .machines
        .plug(machine::PlugRequest {
            machine: runs.id.clone(),
            device: Some(model::Device {
                kind: Some(model::device::Kind::Block(model::BlockDevice {
                    name: String::from("data"),
                    disk: data.id.clone(),
                    mount_at: None,
                })),
            }),
        })
        .await?
        .into_inner();
    let unplugged = driving
        .machines
        .unplug(machine::UnplugRequest {
            machine: runs.id.clone(),
            name: String::from("data"),
        })
        .await?
        .into_inner();
    let has = |placed: &cluster::Placed| {
        placed
            .shape
            .iter()
            .flat_map(|shape| &shape.devices)
            .any(|device| {
                matches!(&device.kind, Some(model::device::Kind::Block(block)) if block.name == "data")
            })
    };
    if !has(&plugged) || has(&unplugged) {
        return Err(format!(
            "a plug and an unplug for the running arm64 machine: {plugged:?} {unplugged:?}"
        )
        .into());
    }
    ok("a plug and an unplug for the running arm64 machine are taken");

    let refused = driving
        .machines
        .r#move(machine::MoveRequest {
            machine: runs.id.clone(),
            to: Some(String::from(v3)),
            held_still_at_most: None,
        })
        .await
        .err()
        .ok_or("a machine with a gic-v2 was moved to a worker of a gic-v3 alone")?;
    let why = no_room(&refused)?.why.unwrap_or_default();
    if why != format!("{v3} gives gic-v3 and the machine needs gic-v2") {
        return Err(format!("a move to {v3}: {why}").into());
    }
    ok(&format!("a move from gic-v2 to a gic-v3 alone: {why}"));

    let moving = driving
        .machines
        .r#move(machine::MoveRequest {
            machine: runs.id.clone(),
            to: Some(String::from(both)),
            held_still_at_most: None,
        })
        .await?
        .into_inner();
    if moving.moving.as_deref() != Some(both) {
        return Err(format!("the move to {both}: {:?}", moving.moving).into());
    }
    ok(&format!(
        "a move between two workers that give a gic-v2: {v2} to {both}"
    ));
    println!("PASS");
    Ok(())
}

/// After the roll: the leader raises the rules to 8 by itself, and the
/// machine started at 7 runs on where it was through the raise.
async fn raised(at: &str, machine: &str, on: &str) -> Result<(), Failed> {
    let api = channel(at, PORT)?;
    let proof = proof()?;
    let mut driving = Driving {
        cluster: ClusterClient::with_interceptor(api.clone(), proof.clone()),
        disks: DiskClient::with_interceptor(api.clone(), proof.clone()),
        machines: MachineClient::with_interceptor(api, proof),
    };
    let cluster = &driving.cluster;
    until("the rules raised to 8", || {
        let mut cluster = cluster.clone();
        async move {
            let rules = cluster
                .version(api::VersionRequest {})
                .await
                .ok()?
                .into_inner()
                .rules;
            (rules >= 8).then_some(())
        }
    })
    .await?;
    ok("the leader raises the rules from 7 to 8 with the machine running");
    let placed = driving.runs(machine).await?;
    if placed.on.as_deref() != Some(on) {
        return Err(format!(
            "machine {machine} is on {:?} after the raise, not {on}",
            placed.on
        )
        .into());
    }
    ok(&format!("machine {machine} still runs on {on} at rules 8"));
    Ok(())
}

/// Below the eighth rules: the arm64 worker is held up and takes nothing; a
/// machine of x86-64 runs on the x86-64 worker, so that the raise to 8 finds
/// machines running.
async fn at_seven(driving: &mut Driving, x86: &str, arm: &str) -> Result<(), Failed> {
    let held = until(&format!("{arm} held up"), || {
        let cluster = driving.cluster.clone();
        let arm = String::from(arm);
        async move { member(cluster, arm).await?.held }
    })
    .await?;
    if held != ARM_HELD {
        return Err(format!("{arm} is held up for another reason: {held}").into());
    }
    ok(&format!("{arm} says: {held}"));
    let asked = driving
        .disks
        .from_image(disk::FromImageRequest {
            image: String::from("registry.example/mixed:1"),
            architecture: Some(Architecture::Arm64 as i32),
            ..Default::default()
        })
        .await;
    match asked {
        Err(status) if status.code() == tonic::Code::Unavailable => {
            ok("a disk of arm64 is refused below rules 8");
        }
        Ok(made) if made.get_ref().architecture.is_none() => {
            ok(
                "a control node of a build before rules 8 makes the disk and ignores the architecture it does not know",
            );
        }
        other => return Err(format!("a disk of arm64 below rules 8: {other:?}").into()),
    }
    let disk = driving.image_disk(None).await?;
    let placed = driving.running(&disk.id, None).await?;
    let runs = driving.runs(&placed.id).await?;
    if runs.on.as_deref() != Some(x86) {
        return Err(format!("the machine runs on {:?}, not on {x86}", runs.on).into());
    }
    ok(&format!("machine {} runs on {x86} at rules 7", runs.id));
    Ok(())
}

/// From the eighth rules: everything the proof names.
/// An arm64 machine hibernated on the arm64 worker wakes there again, with
/// another arm64 machine running there and the x86-64 worker beside it. A
/// wake is placed by what the machine needs, never by one guest of the
/// cluster's; on real hosts the x86-64 worker has other guest files, and the
/// arm64 worker carries the machine on over the assets its state was taken
/// on. The stand-ins give the x86-64 worker more room, so that a wake placed
/// by room alone would land there.
async fn hibernated_and_woken(driving: &mut Driving, id: &str, arm: &str) -> Result<(), Failed> {
    let disk = driving.image_disk(Some(Architecture::Arm64)).await?;
    let beside = driving.running(&disk.id, None).await?;
    let beside = driving.runs(&beside.id).await?;
    if beside.on.as_deref() != Some(arm) {
        return Err(format!("a second machine of arm64 runs on {:?}", beside.on).into());
    }
    driving
        .machines
        .hibernate(machine::HibernateRequest {
            machine: String::from(id),
        })
        .await?;
    let machines = &driving.machines;
    until(&format!("machine {id} hibernated"), || {
        let mut machines = machines.clone();
        async move {
            let one = machines
                .get(machine::GetRequest {
                    machine: String::from(id),
                })
                .await
                .ok()?
                .into_inner();
            (one.phase() == model::Phase::Hibernated).then_some(())
        }
    })
    .await?;
    ok(&format!("machine {id} of arm64 is hibernated on {arm}"));
    driving
        .machines
        .wake(machine::WakeRequest {
            machine: String::from(id),
        })
        .await?;
    let woken = driving.runs(id).await?;
    if woken.on.as_deref() != Some(arm) {
        return Err(format!("machine {id} of arm64 woke on {:?}", woken.on).into());
    }
    ok(&format!(
        "machine {id} of arm64 wakes on {arm} again, the x86-64 worker beside it"
    ));
    Ok(())
}

async fn at_eight(driving: &mut Driving, x86: &str, arm: &str) -> Result<(), Failed> {
    let arm_member = until(&format!("{arm} no longer held up"), || {
        let cluster = driving.cluster.clone();
        let arm = String::from(arm);
        async move {
            let member = member(cluster, arm).await?;
            (member.held.is_none() && member.has.is_some()).then_some(member)
        }
    })
    .await?;
    if arm_member.has.map(|has| has.architecture) != Some(Architecture::Arm64 as i32) {
        return Err(format!("{arm} does not say it is arm64").into());
    }
    ok(&format!("{arm} says it is arm64 and is not held up"));

    let x86_disk = driving.image_disk(Some(Architecture::X8664)).await?;
    let arm_disk = driving.image_disk(Some(Architecture::Arm64)).await?;
    if arm_disk.architecture != Some(Architecture::Arm64 as i32) {
        return Err(format!("disk {} is not of arm64", arm_disk.id).into());
    }
    ok("a disk of each architecture is made from an image");

    let x86_machine = driving.running(&x86_disk.id, None).await?;
    let arm_machine = driving.running(&arm_disk.id, None).await?;
    let x86_runs = driving.runs(&x86_machine.id).await?;
    let arm_runs = driving.runs(&arm_machine.id).await?;
    if x86_runs.on.as_deref() != Some(x86) || arm_runs.on.as_deref() != Some(arm) {
        return Err(format!("placed on {:?} and {:?}", x86_runs.on, arm_runs.on).into());
    }
    ok(&format!(
        "a machine of each runs on its own: {} on {x86}, {} on {arm}",
        x86_runs.id, arm_runs.id
    ));

    let named_disk = driving.image_disk(Some(Architecture::Arm64)).await?;
    let named = driving
        .running(&named_disk.id, Some(x86))
        .await
        .err()
        .ok_or("a machine of arm64 was taken by the x86-64 worker")?;
    let why = no_room(&named)?.why.unwrap_or_default();
    if why != format!("{x86} is x86-64 and the machine is arm64") {
        return Err(format!("named on {x86}: {why}").into());
    }
    ok(&format!("named on {x86}: {why}"));

    driving
        .cluster
        .exclude(api::ExcludeRequest {
            node: String::from(arm),
        })
        .await?;
    let none = driving
        .running(&named_disk.id, None)
        .await
        .err()
        .ok_or("a machine of arm64 was placed with its worker excluded")?;
    let why = no_room(&none)?.why.unwrap_or_default();
    if why != format!("no worker of arm64 can take the machine: {arm} is excluded") {
        return Err(format!("no worker covers it: {why}").into());
    }
    ok(&format!("no worker covers it: {why}"));
    driving
        .cluster
        .include(api::IncludeRequest {
            node: String::from(arm),
        })
        .await?;

    let raw = driving
        .disks
        .create(disk::CreateRequest {
            size: 1 << 30,
            ..Default::default()
        })
        .await?
        .into_inner();
    let raw = driving.ready(raw.id).await?;
    let efi = driving
        .machines
        .create(machine::CreateRequest {
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: raw.id,
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 28,
                        most: None,
                    }),
                    architecture: Some(Architecture::Arm64 as i32),
                })),
            }),
            ..Default::default()
        })
        .await
        .err()
        .ok_or("an efi machine of arm64 was made")?;
    if detail::<model::NoFirmwareThere>(&efi, "virtax.machine.NoFirmwareThere").is_none() {
        return Err(format!("an efi machine of arm64: {efi:?}").into());
    }
    ok(&format!("an efi machine of arm64: {}", efi.message()));

    let point = driving
        .machines
        .capture(machine::CaptureRequest {
            machine: arm_runs.id.clone(),
            ..Default::default()
        })
        .await?
        .into_inner();
    let other_copy = driving
        .disks
        .copy(disk::CopyRequest {
            disk: x86_disk.id.clone(),
            ..Default::default()
        })
        .await?
        .into_inner();
    let other_copy = driving.ready(other_copy.id).await?;
    let from_point = driving
        .machines
        .create(machine::CreateRequest {
            start: Some(model::Start {
                from: Some(model::start::From::Point(model::FromPoint {
                    point: point.id.clone(),
                    disk: other_copy.id,
                })),
            }),
            ..Default::default()
        })
        .await
        .err()
        .ok_or("a machine from an arm64 point took an x86-64 boot disk")?;
    if detail::<model::OtherArchitecture>(&from_point, "virtax.machine.OtherArchitecture").is_none()
    {
        return Err(format!("another architecture's point: {from_point:?}").into());
    }
    ok(&format!(
        "a point of arm64 with an x86-64 boot disk: {}",
        from_point.message()
    ));

    let moved = driving
        .machines
        .r#move(machine::MoveRequest {
            machine: arm_runs.id.clone(),
            to: Some(String::from(x86)),
            held_still_at_most: None,
        })
        .await
        .err()
        .ok_or("a machine of arm64 was moved to the x86-64 worker")?;
    ok(&format!(
        "a move across architectures: {}",
        no_room(&moved)?.why.unwrap_or_default()
    ));

    hibernated_and_woken(driving, &arm_runs.id, arm).await?;

    driving
        .cluster
        .drain(api::DrainRequest {
            node: String::from(arm),
        })
        .await?;
    let stays = until("the drained machine to say it stays", || {
        let mut machines = driving.machines.clone();
        let id = arm_runs.id.clone();
        async move {
            let one = machines
                .get(machine::GetRequest { machine: id })
                .await
                .ok()?
                .into_inner();
            one.waiting.filter(|waiting| {
                waiting.starts_with("it stays where it is while its worker drains")
            })
        }
    })
    .await?;
    ok(&format!("a drain leaves {}: {stays}", arm_runs.id));
    if member(driving.cluster.clone(), String::from(arm))
        .await
        .map(|member| member.membership())
        != Some(cluster::Membership::Draining)
    {
        return Err(format!("{arm} is no longer draining").into());
    }
    ok(&format!("{arm} stays draining"));
    driving
        .cluster
        .undrain(api::UndrainRequest {
            node: String::from(arm),
        })
        .await?;

    let totals = driving
        .cluster
        .totals(api::TotalsRequest {})
        .await?
        .into_inner();
    let by: Vec<(i32, u32)> = totals
        .by_architecture
        .iter()
        .map(|one| (one.architecture, one.workers))
        .collect();
    if by
        != vec![
            (Architecture::X8664 as i32, 1),
            (Architecture::Arm64 as i32, 1),
        ]
    {
        return Err(format!("totals by architecture: {by:?}").into());
    }
    for one in &totals.by_architecture {
        ok(&format!(
            "totals of {}: {} workers, {} machines, {} processors",
            virtax_cluster::apply::architecture::word(virtax_cluster::apply::architecture::of(
                one.architecture
            )),
            one.workers,
            one.machines,
            one.cpus
        ));
    }
    Ok(())
}
