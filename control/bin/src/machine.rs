use std::net::Ipv4Addr;
use std::pin::Pin;

use tokio_stream::{Stream, StreamExt};
use tonic::{Code, Request, Response, Status, Streaming};
use virtax_cluster::proto::{
    CaptureMachine, CapturedDisk, CreateMachine, HibernateMachine, MoveMachine, NewDevice, NewNet,
    PauseMachine, Placed, PlugDevice, RemoveMachine, Removed, ResizeMachine, ResumeMachine,
    SetEgress, SetNames, StartMachine, StopMachine, UnplugDevice, UpdateMachine, WakeMachine,
    Wanted, change::Change, new_device,
};
use virtax_control_api::machine::machine_server::Machine as Service;
use virtax_control_api::machine::{
    BackRequest, CaptureRequest, Chunk, ConsoleRequest, CreateRequest, EgressRequest, GetRequest,
    HibernateRequest, ListAnswer, ListRequest, MoveRequest, MovingRequest, NamesRequest,
    NotArriving, NotHeard, NotSettled, PauseRequest, PlugRequest, RemoveAnswer, RemoveRequest,
    ResizeRequest, ResumeRequest, StartRequest, StopRequest, UnplugRequest, UpdateRequest,
    WakeRequest, console_request,
};
use virtax_machine::proto::{
    Device, NoSuchMachine, NotOfTheNetwork, Point, Size, Start, device, start,
};

use crate::api::{Agrees, Api, Kind, new_id, now};
use crate::failure;
use crate::things::matches;

pub fn no_such_machine(machine: &str) -> Status {
    failure::failure(
        Code::NotFound,
        "no such machine",
        "virtax.machine.NoSuchMachine",
        &NoSuchMachine {
            machine: machine.to_owned(),
        },
    )
}

fn addresses(block: &str) -> Result<(Ipv4Addr, u32), Status> {
    let unreadable = || {
        Status::failed_precondition(format!(
            "the configuration's addresses are not an IPv4 block: {block}"
        ))
    };
    let (address, prefix) = block.split_once('/').ok_or_else(unreadable)?;
    let address: Ipv4Addr = address.parse().map_err(|_| unreadable())?;
    let prefix: u32 = prefix.parse().map_err(|_| unreadable())?;
    let size = 1u32.checked_shl(32 - prefix.min(32)).unwrap_or(0);
    if !(1..=30).contains(&prefix) {
        return Err(unreadable());
    }
    let first = u32::from(address) & !(size - 1);
    Ok((Ipv4Addr::from(first + 2), size - 3))
}

/// The refusal of `given` for a net on a network whose nets' addresses come
/// from `range`, unless it is an address a net may have: one of the range,
/// and not the range's own address, its gateway's (the next) or its last,
/// which would reach every machine.
fn given_address(given: &str, range: &str) -> Result<(), Status> {
    let refused = || {
        failure::failure(
            Code::InvalidArgument,
            "the address is not one of the network's range",
            "virtax.machine.NotOfTheNetwork",
            &NotOfTheNetwork {
                address: given.to_owned(),
                range: range.to_owned(),
            },
        )
    };
    let address: Ipv4Addr = given.parse().map_err(|_| refused())?;
    let (start, length) = range.split_once('/').ok_or_else(refused)?;
    let start: Ipv4Addr = start.parse().map_err(|_| refused())?;
    let length: u32 = length.parse().map_err(|_| refused())?;
    if !(1..=30).contains(&length) {
        return Err(refused());
    }
    let size = 1u32 << (32 - length);
    let first = u32::from(start) & !(size - 1);
    let last = first + (size - 1);
    let at = u32::from(address);
    if at < first + 2 || at >= last {
        return Err(refused());
    }
    Ok(())
}

impl Api {
    fn new_devices(
        &self,
        state: &virtax_cluster::state::State,
        devices: Vec<device::Kind>,
    ) -> Result<Vec<NewDevice>, Status> {
        let common = self.cluster.common();
        let block = common.addresses.as_str().to_owned();
        addresses(&block)?;
        let kept: Vec<String> = common
            .host_services
            .iter()
            .map(|service| {
                let at = service.at.to_string();
                at.parse::<Ipv4Addr>().map_or(at, |at| at.to_string())
            })
            .collect();
        devices
            .into_iter()
            .map(|device| {
                let kind = match device {
                    device::Kind::Block(block) => new_device::Kind::Block(block),
                    device::Kind::Net(net) => {
                        if let Some(given) =
                            net.address.as_deref().filter(|given| !given.is_empty())
                        {
                            let range = state
                                .table::<virtax_cluster::state::Networks>()
                                .get(&net.network)
                                .and_then(|network| network.range.as_deref())
                                .unwrap_or(&block);
                            given_address(given, range)?;
                        }
                        new_device::Kind::Net(NewNet {
                            name: net.name,
                            network: net.network,
                            address: net.address.unwrap_or_default(),
                            egress: net.egress,
                            names: crate::limits::names(&net.names)?,
                            pick_from: block.clone(),
                            kept: kept.clone(),
                        })
                    }
                };
                Ok(NewDevice { kind: Some(kind) })
            })
            .collect()
    }

    fn machine(&self, id: &str) -> Result<Placed, Status> {
        self.state()
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(id))
            .cloned()
            .ok_or_else(|| no_such_machine(id))
    }
}

/// How long the agreement of a removal may take to reach this node's changes
/// before the disks it leaves are not told.
const SEEN_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

/// A removal watched from before it is proposed, so that the disks it leaves
/// are named as the machine had them at the change that removed it, whatever
/// was agreed between this node's read and that change.
struct Watching {
    changes: Option<virtax_cluster::agreed::Receiver>,
    installed: u64,
    from: virtax_cluster::Position,
    before: std::sync::Arc<virtax_cluster::state::State>,
}

impl Watching {
    fn start(repository: &virtax_cluster::Repository) -> Self {
        let changes = repository.subscribe();
        let installed = repository.snapshots_installed();
        let (from, before) = repository.agreed();
        Self {
            changes,
            installed,
            from,
            before,
        }
    }

    /// The disks the machine had at `at`, the change that removed it; none
    /// when that cannot be told exactly, said in the log.
    async fn left(
        mut self,
        repository: &virtax_cluster::Repository,
        machine: &str,
        at: virtax_cluster::Position,
    ) -> Vec<String> {
        match self.between(repository, at).await {
            Ok(between) => left_of(&self.before, &between, machine),
            Err(why) => {
                tracing::warn!(
                    machine,
                    why,
                    "the disks a removed machine leaves cannot be told exactly, so none are named"
                );
                Vec::new()
            }
        }
    }

    /// Every change agreed after the read and before `at`, in order.
    async fn between(
        &mut self,
        repository: &virtax_cluster::Repository,
        at: virtax_cluster::Position,
    ) -> Result<Vec<virtax_cluster::Agreed>, &'static str> {
        use tokio::sync::broadcast::error::RecvError;
        let Some(changes) = self.changes.as_mut() else {
            return Err("this node keeps no copy of the state");
        };
        let mut between = Vec::new();
        loop {
            let Ok(next) = tokio::time::timeout(SEEN_WITHIN, changes.recv()).await else {
                return Err(if repository.snapshots_installed() == self.installed {
                    "the removal was not seen among this node's changes in time"
                } else {
                    "a snapshot replaced this node's state meanwhile"
                });
            };
            let agreed = match next {
                Ok(agreed) => agreed,
                Err(RecvError::Lagged(_)) => return Err("this node fell behind its changes"),
                Err(RecvError::Closed) => return Err("this node's changes ended"),
            };
            if agreed.at.0 >= at.0 {
                break;
            }
            if agreed.at.0 > self.from.0 {
                between.push(agreed);
            }
        }
        if repository.snapshots_installed() != self.installed {
            return Err("a snapshot replaced this node's state meanwhile");
        }
        Ok(between)
    }
}

/// The disks `machine` has as blocks once `between` is applied to `before`,
/// its boot disk first. Only a plug or an unplug of the machine itself
/// changes its blocks, so `before` is read as it is unless one is among them;
/// then every change is applied again, in order, as every node applied it.
fn left_of(
    before: &virtax_cluster::state::State,
    between: &[virtax_cluster::Agreed],
    machine: &str,
) -> Vec<String> {
    let alters = between.iter().any(|agreed| match &agreed.change.change {
        Some(Change::PlugDevice(plug)) => plug.machine == machine,
        Some(Change::UnplugDevice(unplug)) => unplug.machine == machine,
        _ => false,
    });
    if !alters {
        return disks_of(before, machine);
    }
    let mut state = before.clone();
    for agreed in between {
        let _ = virtax_cluster::apply::apply_to(&mut state, agreed.change.clone());
    }
    disks_of(&state, machine)
}

/// The disks a machine has as blocks in `state`, its boot disk first.
fn disks_of(state: &virtax_cluster::state::State, machine: &str) -> Vec<String> {
    let mut blocks: Vec<(bool, String)> = state
        .table::<virtax_cluster::state::Machines>()
        .get(&String::from(machine))
        .into_iter()
        .flat_map(|placed| placed.shape.iter().flat_map(|shape| &shape.devices))
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Block(block)) => Some((block.name != "boot", block.disk.clone())),
            _ => None,
        })
        .collect();
    blocks.sort_by_key(|(after_boot, _)| *after_boot);
    blocks.into_iter().map(|(_, disk)| disk).collect()
}

/// A move as the cluster decides it: whether the machine is there is
/// applying the move's to say, not this node's copy of the state. A machine
/// this node's copy has arriving is refused before anything is proposed, as
/// one on its way: below the ninth rules applying a move does not refuse it.
pub(crate) async fn moved(agrees: &impl Agrees, request: MoveRequest) -> Result<Placed, Status> {
    if let Some(refusal) = arriving(&agrees.state(), &request.machine) {
        return Err(refusal);
    }
    let held_still_at_most = held_still(request.held_still_at_most)?;
    let to = request.to.unwrap_or_default();
    let moving = request.machine.clone();
    let target = to.clone();
    agrees
        .propose(Change::MoveMachine(MoveMachine {
            machine: request.machine,
            to,
            held_still_at_most,
            draining: String::new(),
        }))
        .await
        .map_err(|status| {
            let state = agrees.state();
            let on = state
                .table::<virtax_cluster::state::Machines>()
                .get(&moving)
                .and_then(|machine| machine.on.clone());
            let asked = crate::no_room::Asked {
                named: (!target.is_empty()).then_some(target.as_str()),
                not: on.as_deref(),
                ..crate::no_room::Asked::of_machine(&state, &moving)
            };
            match target.is_empty() {
                true => crate::no_room::said_of(&state, status, asked),
                false => crate::no_room::said_of_named(&state, status, asked),
            }
        })
}

/// A start as the cluster decides it, refused before anything is proposed
/// while a secret or a store the machine's environment names is gone in this
/// node's copy ([`virtax_cluster::apply::start_secrets_refused`]): below the
/// rules that judge it at the change too, applying a start does not refuse it.
pub(crate) async fn started(agrees: &impl Agrees, machine: String) -> Result<Wanted, Status> {
    if let Some(refusal) = virtax_cluster::apply::start_secrets_refused(&agrees.state(), &machine) {
        return Err(failure::of_refusal(refusal));
    }
    machine_not_lost(&agrees.state(), &machine)?;
    let machine_id = machine.clone();
    agrees
        .propose(Change::StartMachine(StartMachine {
            machine,
            on: String::new(),
        }))
        .await
        .map_err(|status| {
            let state = agrees.state();
            crate::no_room::said_of(
                &state,
                status,
                crate::no_room::Asked::of_machine(&state, &machine_id),
            )
        })
}

/// A resize as the cluster decides it, refused before anything is proposed
/// while this node's copy has the machine arriving, as a move is.
pub(crate) async fn resized(
    agrees: &impl Agrees,
    request: ResizeRequest,
) -> Result<Placed, Status> {
    if let Some(refusal) = arriving(&agrees.state(), &request.machine) {
        return Err(refusal);
    }
    let resizing = request.machine.clone();
    let (cpus, memory) = (request.cpus, request.memory);
    agrees
        .propose(Change::ResizeMachine(ResizeMachine {
            machine: request.machine,
            cpus: request.cpus,
            memory: request.memory,
        }))
        .await
        .map_err(|status| {
            let state = agrees.state();
            let machine = state
                .table::<virtax_cluster::state::Machines>()
                .get(&resizing)
                .cloned()
                .unwrap_or_default();
            let shape = machine.shape.unwrap_or_default();
            let asked = crate::no_room::Asked {
                cpus: cpus.unwrap_or(shape.cpus),
                more: memory.unwrap_or(shape.memory).saturating_sub(shape.memory),
                named: machine.on.as_deref(),
                not: None,
                under: virtax_cluster::apply::Under::Nothing,
            };
            crate::no_room::said_of_named(&state, status, asked)
        })
}

/// An unplug as the cluster decides it, refused before anything is
/// proposed while this node's copy has the machine arriving, as a move is.
pub(crate) async fn unplugged(
    agrees: &impl Agrees,
    request: UnplugRequest,
) -> Result<Placed, Status> {
    let state = agrees.state();
    if let Some(refusal) = arriving(&state, &request.machine)
        .or_else(|| paused_block(&state, &request.machine, &request.name))
    {
        return Err(refusal);
    }
    agrees
        .propose(Change::UnplugDevice(UnplugDevice {
            machine: request.machine,
            name: request.name,
        }))
        .await
}

/// The refusal of a move, a resize, a plug or an unplug of `machine` while
/// it arrives on the worker it last moved to, in the words applying each
/// refuses it with from the ninth rules; none for a machine that does not arrive, or is not known.
fn arriving(state: &virtax_cluster::state::State, machine: &str) -> Option<Status> {
    let placed = state
        .table::<virtax_cluster::state::Machines>()
        .get(&String::from(machine))
        .filter(|placed| placed.arriving.is_some())?;
    Some(crate::failure::of_refusal(
        virtax_machine::proto::WrongPhase {
            phase: placed.phase,
            toward: Some(placed.wanted),
        }
        .into(),
    ))
}

/// The refusal of an unplug of block `name` from `machine` while it is
/// paused: its guest cannot let the disk go, nor write what it still holds
/// for it, until it runs. A net is taken from a paused machine; none for a
/// machine that is not paused, or is not known.
fn paused_block(state: &virtax_cluster::state::State, machine: &str, name: &str) -> Option<Status> {
    let placed = state
        .table::<virtax_cluster::state::Machines>()
        .get(&String::from(machine))
        .filter(|placed| placed.phase() == virtax_machine::proto::Phase::Paused)
        .filter(|placed| block_names(placed).iter().any(|block| block == name))?;
    Some(crate::failure::of_refusal(
        virtax_machine::proto::WrongPhase {
            phase: placed.phase,
            toward: Some(placed.wanted),
        }
        .into(),
    ))
}

/// The names of a machine's blocks, in the order of its devices.
fn block_names(machine: &Placed) -> Vec<String> {
    machine
        .shape
        .iter()
        .flat_map(|shape| &shape.devices)
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Block(block)) => Some(block.name.clone()),
            _ => None,
        })
        .collect()
}

/// Whether applying a capture refused its disks because a plug or an unplug
/// of the machine was agreed between the read that named them and the
/// capture.
fn crossed(refused: &Status) -> bool {
    failure::detail_of::<virtax_cluster::proto::Malformed>(refused).is_some_and(|malformed| {
        virtax_cluster::apply::CAPTURE_CROSSED.contains(&malformed.what.as_str())
    })
}

/// A capture of the machine with a disk for each of its blocks. A plug or an
/// unplug agreed between the read and the capture makes applying it refuse
/// the disks; this node has reached that refusal when it is answered, so the
/// blocks are read again and the capture is asked again, for as long as that
/// happens. Each try is a change of its own, decided whole, so a caller that
/// gives up between tries leaves nothing half-done.
///
/// Whether the machine is there, and whether its disks are let go and whole,
/// is applying the capture's to say, not this node's copy of the state, which
/// may be behind: a machine this node has not seen is asked for with no
/// disks, and if the cluster has it with blocks, that refusal is a crossing
/// like any other. Before the fourth rules applying does not judge the disks,
/// so this node does.
pub(crate) async fn captured(
    agrees: &impl Agrees,
    request: CaptureRequest,
) -> Result<Point, Status> {
    machine_not_lost(&agrees.state(), &request.machine)?;
    loop {
        let state = agrees.state();
        let disks = state
            .table::<virtax_cluster::state::Machines>()
            .get(&request.machine)
            .map(block_names)
            .unwrap_or_default()
            .into_iter()
            .map(|name| {
                Ok(CapturedDisk {
                    name,
                    disk: new_id(Kind::Disk)?,
                    live: new_id(Kind::Layer)?,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        drop(state);
        match agrees
            .propose(Change::CaptureMachine(CaptureMachine {
                machine: request.machine.clone(),
                point: new_id(Kind::Point)?,
                made: Some(now()),
                described: request.described.clone(),
                disks,
            }))
            .await
        {
            Err(refused) if crossed(&refused) => {}
            answered => return answered,
        }
    }
}

/// The detail name of a machine that is not between two workers, as the
/// machine service's back answers it.
const NOT_ARRIVING: &str = "virtax.control.machine.NotArriving";

fn not_arriving(machine: String) -> Status {
    failure::failure(
        Code::FailedPrecondition,
        "the machine is not between two workers",
        NOT_ARRIVING,
        &NotArriving { machine },
    )
}

/// A refusal of bringing a machine back as back answers it: applying the
/// change names a machine not between two workers in the cluster's words, and
/// back has one name for it, whichever found it.
fn as_back_answers(refused: Status) -> Status {
    if failure::detail_name(&refused).as_deref()
        == Some(<virtax_cluster::proto::NotArriving as virtax_cluster::apply::Named>::NAME)
    {
        return failure::renamed(&refused, NOT_ARRIVING);
    }
    refused
}

type Typed = Pin<Box<dyn Stream<Item = Result<Chunk, Status>> + Send>>;

/// Each device's kind; a device without one is refused before this.
fn kinds(devices: &[Device]) -> Vec<device::Kind> {
    devices
        .iter()
        .filter_map(|device| device.kind.clone())
        .collect()
}

/// A start whose size gives a most with a half left out, with that half the
/// start's own value: that half does not grow.
/// The most processors a machine has: the x86-64 guest's kernel takes no
/// more, and nothing above it is tried anywhere.
pub const MOST_PROCESSORS: u32 = 64;

/// Refuses a machine asked with more than [`MOST_PROCESSORS`], to start with
/// or as the most it may be grown to, before anything is proposed. One from a
/// point takes the point's shape as the record has it.
fn processors(start: Option<&Start>) -> Result<(), Status> {
    let size = match start.and_then(|start| start.from.as_ref()) {
        Some(start::From::Oci(oci)) => oci.size.as_ref(),
        Some(start::From::Efi(efi)) => efi.size.as_ref(),
        Some(start::From::Point(_)) | None => None,
    };
    let Some(size) = size else { return Ok(()) };
    let asked = size
        .most
        .as_ref()
        .and_then(|most| most.cpus)
        .map_or(size.cpus, |most| most.max(size.cpus));
    match asked > MOST_PROCESSORS {
        true => Err(failure::failure(
            tonic::Code::InvalidArgument,
            "a machine has at most 64 processors",
            "virtax.machine.TooManyProcessors",
            &virtax_machine::proto::TooManyProcessors { cpus: asked },
        )),
        false => Ok(()),
    }
}

fn most_filled(start: Option<Start>) -> Option<Start> {
    let fill = |size: &mut Option<Size>| {
        if let Some(size) = size
            && let Some(most) = &mut size.most
        {
            most.cpus = Some(most.cpus.unwrap_or(size.cpus));
            most.memory = Some(most.memory.unwrap_or(size.memory));
        }
    };
    start.map(|mut start| {
        match &mut start.from {
            Some(start::From::Oci(oci)) => fill(&mut oci.size),
            Some(start::From::Efi(efi)) => fill(&mut efi.size),
            Some(start::From::Point(_)) | None => {}
        }
        start
    })
}

use crate::answered::Answered;

#[tonic::async_trait]
impl Service for Api {
    async fn create(&self, request: Request<CreateRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        processors(request.start.as_ref())?;
        let kinds = kinds(&request.devices);
        let state = holding_the_point(self, request.start.as_ref()).await?;
        crate::limits::devices(&request.devices)?;
        if let Some(start::From::Oci(oci)) =
            request.start.as_ref().and_then(|start| start.from.as_ref())
        {
            self.known_services(oci.inside.iter().flat_map(|inside| &inside.services))?;
        }
        stops_by_a_signal(&state, request.start.as_ref())?;
        not_held_for_another(&state, request.start.as_ref(), &kinds)?;
        own_disks(&state, request.start.as_ref(), &kinds)?;
        point_secrets(&state, request.start.as_ref())?;
        if let Some(start::From::Efi(efi)) =
            request.start.as_ref().and_then(|start| start.from.as_ref())
            && efi.architecture.is_some_and(|architecture| {
                architecture != virtax_machine::proto::Architecture::X8664 as i32
            })
            && !virtax_cluster::rules::eighth(&state)
        {
            return Err(self.rules_not_agreed(&state, virtax_cluster::rules::EIGHTH));
        }
        if let Some(start::From::Oci(oci)) =
            request.start.as_ref().and_then(|start| start.from.as_ref())
            && oci.interrupt_controller.is_some()
            && !virtax_cluster::rules::eighth(&state)
        {
            return Err(self.rules_not_agreed(&state, virtax_cluster::rules::EIGHTH));
        }
        let devices = at_the_point_s_places(
            &state,
            request.start.as_ref(),
            self.new_devices(&state, kinds)?,
        );
        let named = request.on.clone().filter(|on| !on.is_empty());
        if named.is_none() {
            crate::no_room::before(&state)?;
        }
        let asked =
            crate::no_room::Asked::of_start(&state, request.start.as_ref(), named.as_deref());
        let (cpus, more, under) = (asked.cpus, asked.more, asked.under.clone());
        self.propose(Change::CreateMachine(CreateMachine {
            id: new_id(Kind::Machine)?,
            made: Some(now()),
            start: most_filled(request.start),
            described: request.described,
            devices,
            on: request.on.unwrap_or_default(),
        }))
        .await
        .map(crate::answered::answer)
        .map_err(|status| {
            let state = self.state();
            let asked = crate::no_room::Asked {
                cpus,
                more,
                named: named.as_deref(),
                not: None,
                under,
            };
            match named.is_some() {
                true => crate::no_room::said_of_named(&state, status, asked),
                false => crate::no_room::said_of(&state, status, asked),
            }
        })
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Placed>, Status> {
        crate::given::Given::given(request.get_ref())?;
        self.machine(&request.into_inner().machine)
            .map(crate::answered::answer)
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let machines = listed(&self.state(), &request);
        Ok(Response::new(ListAnswer {
            machines: machines.into_iter().map(Answered::answered).collect(),
        }))
    }

    async fn update(&self, request: Request<UpdateRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::UpdateMachine(UpdateMachine {
            machine: request.machine,
            described: request.described,
        }))
        .await
        .map(crate::answered::answer)
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let repository = self.cluster.repository();
        let watching = Watching::start(repository);
        let (at, removed) = self
            .propose_at::<Removed>(Change::RemoveMachine(RemoveMachine {
                machine: request.machine.clone(),
            }))
            .await?;
        let left = watching.left(repository, &request.machine, at).await;
        Ok(Response::new(RemoveAnswer {
            removed: removed.removed,
            left,
        }))
    }

    async fn start(&self, request: Request<StartRequest>) -> Result<Response<Wanted>, Status> {
        crate::given::Given::given(request.get_ref())?;
        started(self, request.into_inner().machine)
            .await
            .map(Response::new)
    }

    async fn stop(&self, request: Request<StopRequest>) -> Result<Response<Wanted>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::StopMachine(StopMachine {
            machine: request.machine,
            force: request.force.unwrap_or(false),
            grace: request.grace.unwrap_or(10),
        }))
        .await
        .map(Response::new)
    }

    async fn pause(&self, request: Request<PauseRequest>) -> Result<Response<Wanted>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let machine = request.into_inner().machine;
        self.propose(Change::PauseMachine(PauseMachine { machine }))
            .await
            .map(Response::new)
    }

    async fn resume(&self, request: Request<ResumeRequest>) -> Result<Response<Wanted>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let machine = request.into_inner().machine;
        self.propose(Change::ResumeMachine(ResumeMachine { machine }))
            .await
            .map(Response::new)
    }

    async fn hibernate(
        &self,
        request: Request<HibernateRequest>,
    ) -> Result<Response<Wanted>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let machine = request.into_inner().machine;
        self.propose(Change::HibernateMachine(HibernateMachine { machine }))
            .await
            .map(Response::new)
    }

    async fn wake(&self, request: Request<WakeRequest>) -> Result<Response<Wanted>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let machine = request.into_inner().machine;
        machine_not_lost(&self.state(), &machine)?;
        let woken = machine.clone();
        self.propose(Change::WakeMachine(WakeMachine {
            machine,
            on: String::new(),
        }))
        .await
        .map(Response::new)
        .map_err(|status| {
            let state = self.state();
            crate::no_room::said_of(
                &state,
                status,
                crate::no_room::Asked::of_machine(&state, &woken),
            )
        })
    }

    async fn capture(&self, request: Request<CaptureRequest>) -> Result<Response<Point>, Status> {
        crate::given::Given::given(request.get_ref())?;
        captured(self, request.into_inner())
            .await
            .map(crate::answered::answer)
    }

    async fn r#move(&self, request: Request<MoveRequest>) -> Result<Response<Placed>, Status> {
        crate::given::Given::given(request.get_ref())?;
        moved(self, request.into_inner())
            .await
            .map(crate::answered::answer)
    }

    async fn back(&self, request: Request<BackRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let machine = self.machine(&request.machine)?;
        let (Some(arriving), Some(on)) = (machine.arriving.clone(), machine.on.clone()) else {
            return Err(not_arriving(request.machine));
        };
        let silent = request.silent.unwrap_or(false);
        let (at, _) = self.cluster.repository().agreed();
        let heard = self.runs_on(&on, &request.machine, at.0, silent).await;
        let back = judged(heard, silent);
        tracing::info!(
            machine = %request.machine,
            on = %on,
            at = at.0,
            silent,
            ?heard,
            ?back,
            "the worker the machine moved to was asked whether it runs the machine"
        );
        match back {
            Back::Bring => {}
            Back::RunsThere => {
                return Err(failure::failure(
                    Code::FailedPrecondition,
                    "the worker the machine moved to runs it",
                    "virtax.cluster.RunsThere",
                    &virtax_cluster::proto::RunsThere {
                        machine: request.machine,
                        on,
                    },
                ));
            }
            Back::NotSettled => {
                return Err(failure::failure(
                    Code::Unavailable,
                    "the worker the machine moved to answers and cannot say yet whether it runs the machine",
                    "virtax.control.machine.NotSettled",
                    &NotSettled {
                        machine: request.machine,
                        on,
                    },
                ));
            }
            Back::NotHeard => {
                return Err(failure::failure(
                    Code::FailedPrecondition,
                    "the worker the machine moved to has not said whether it runs the machine",
                    "virtax.control.machine.NotHeard",
                    &NotHeard {
                        machine: request.machine,
                        on,
                    },
                ));
            }
        }
        self.propose(Change::BringBack(virtax_cluster::proto::BringBack {
            machine: request.machine,
            from: arriving.from,
            to: on,
        }))
        .await
        .map_err(as_back_answers)
        .map(crate::answered::answer)
    }

    async fn resize(&self, request: Request<ResizeRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        resized(self, request).await.map(crate::answered::answer)
    }

    async fn plug(&self, request: Request<PlugRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let kinds = kinds(request.device.as_slice());
        crate::limits::devices(&request.device)?;
        let state = self.state();
        not_held_for_another(&state, None, &kinds)?;
        if let Some(refusal) = arriving(&state, &request.machine) {
            return Err(refusal);
        }
        let device = self.new_devices(&state, kinds)?.pop();
        self.propose(Change::PlugDevice(PlugDevice {
            machine: request.machine,
            device,
        }))
        .await
        .map(crate::answered::answer)
    }

    async fn unplug(&self, request: Request<UnplugRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        unplugged(self, request).await.map(crate::answered::answer)
    }

    async fn names(&self, request: Request<NamesRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let names = crate::limits::names(&request.names)?;
        self.propose(Change::SetNames(SetNames {
            machine: request.machine,
            net: request.net,
            names,
        }))
        .await
        .map(crate::answered::answer)
    }

    async fn egress(&self, request: Request<EgressRequest>) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        crate::limits::rules(request.egress.as_ref())?;
        self.propose(Change::SetEgress(SetEgress {
            machine: request.machine,
            net: request.net,
            egress: request.egress,
        }))
        .await
        .map(crate::answered::answer)
    }

    async fn moving(
        &self,
        request: Request<MovingRequest>,
    ) -> Result<Response<crate::reach::Progress>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let machine = request.into_inner().machine;
        let progress = self.progress(&machine).await?;
        Ok(Response::new(Box::pin(self.ending(progress))))
    }

    async fn console(
        &self,
        request: Request<Streaming<ConsoleRequest>>,
    ) -> Result<Response<Typed>, Status> {
        let mut incoming = request.into_inner();
        let machine = match incoming.message().await?.and_then(|first| first.request) {
            Some(console_request::Request::Machine(machine)) => Some(machine),
            Some(console_request::Request::Typed(_)) | None => None,
        };
        crate::given::console_start(machine.as_ref())?;
        let machine = machine.unwrap_or_default();
        let (typed, refusals) = crate::given::after_opening(incoming, |message: ConsoleRequest| {
            Ok(match crate::given::more(message.request)? {
                console_request::Request::Typed(chunk) => Some(chunk.bytes),
                console_request::Request::Machine(_) => None,
            })
        });
        let written = self.serial(&machine, typed).await?;
        Ok(Response::new(Box::pin(self.ending(
            crate::given::answering(
                written.map(|piece| piece.map(|bytes| Chunk { bytes })),
                refusals,
            ),
        ))))
    }
}

/// The longest a move may hold its machine still, as the cluster keeps it:
/// a span of more than nothing, or none when not asked for.
pub fn held_still(span: Option<i64>) -> Result<Option<u64>, Status> {
    match span {
        None => Ok(None),
        Some(span) => u64::try_from(span)
            .ok()
            .filter(|span| *span > 0)
            .map(Some)
            .ok_or_else(|| {
                crate::failure::failure(
                    tonic::Code::InvalidArgument,
                    "the longest a machine may be held still is more than nothing",
                    "virtax.control.machine.NotASpan",
                    &virtax_control_api::machine::NotASpan {
                        held_still_at_most: span,
                    },
                )
            }),
    }
}

/// The machines `request` asks for, in the order they were made.
fn listed(state: &virtax_cluster::state::State, request: &ListRequest) -> Vec<Placed> {
    let machines = state.table::<virtax_cluster::state::Machines>();
    let found: Box<dyn Iterator<Item = &Placed>> = match (&request.on, &request.disk) {
        (Some(on), _) => Box::new(
            machines.by_in_order::<virtax_cluster::state::MachineOn>(on.clone()..=on.clone()),
        ),
        (None, Some(disk)) => Box::new(
            machines.by_in_order::<virtax_cluster::state::MachineDisk>(disk.clone()..=disk.clone()),
        ),
        (None, None) => Box::new(machines.in_order()),
    };
    state
        .in_taken_order::<virtax_cluster::state::Machines>(found)
        .into_iter()
            .filter(|&machine| request.on.as_ref().is_none_or(|on| machine.on.as_ref() == Some(on))).filter(|&machine| request.phase.is_none_or(|phase| machine.phase == phase))
            .filter(|machine| {
                request.kind.is_none_or(|kind| machine.shape.as_ref().is_some_and(|shape| shape.kind == kind))
            })
            .filter(|machine| {
                let devices = machine.shape.iter().flat_map(|shape| &shape.devices);
                let mut devices = devices.clone();
                request.network.as_ref().is_none_or(|network| {
                    devices.clone().any(|device| matches!(&device.kind, Some(device::Kind::Net(net)) if &net.network == network))
                }) && request.disk.as_ref().is_none_or(|disk| {
                    devices.any(|device| matches!(&device.kind, Some(device::Kind::Block(block)) if &block.disk == disk))
                })
            })
            .filter(|machine| matches(*machine, request.matching.as_ref()))
            .cloned().collect()
}

#[cfg(test)]
mod held_still_tests;
#[cfg(test)]
mod list_tests;

/// What `back` does on what the worker the machine moved to said.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Back {
    Bring,
    RunsThere,
    NotSettled,
    NotHeard,
}

/// Only a worker that answers nothing is taken on the caller's word that it
/// does not run the machine; one that answers and cannot settle it yet is
/// asked again later, whatever the caller says.
pub(crate) fn judged(heard: crate::reach::Heard, silent: bool) -> Back {
    use crate::reach::Heard;
    match heard {
        Heard::Said(false) => Back::Bring,
        Heard::Said(true) => Back::RunsThere,
        Heard::Unsettled { .. } => Back::NotSettled,
        Heard::Silent if silent => Back::Bring,
        Heard::Silent => Back::NotHeard,
    }
}

#[cfg(test)]
mod arriving_tests;
#[cfg(test)]
mod back_tests;
#[cfg(test)]
mod not_arriving_tests;
#[cfg(test)]
mod paused_tests;

#[cfg(test)]
mod left_tests;

#[cfg(test)]
mod capture_tests;

/// A machine to start from a disk whose image says a stop signal that is no
/// signal, with none of the caller's own, refused as the request comes in:
/// apply makes such a machine as every build before did, so the refusal is
/// this node's own, before anything is proposed.
fn stops_by_a_signal(
    state: &virtax_cluster::state::State,
    start: Option<&virtax_machine::proto::Start>,
) -> Result<(), Status> {
    let Some(start::From::Oci(oci)) = start.and_then(|start| start.from.as_ref()) else {
        return Ok(());
    };
    let says = state
        .table::<virtax_cluster::state::Disks>()
        .get(&oci.disk)
        .and_then(|disk| disk.says.as_ref());
    let run = oci.inside.as_ref().and_then(|inside| inside.run.as_ref());
    match virtax_cluster::image_says::stop_signal_not_a_signal(run, says) {
        Some(signal) => Err(crate::failure::refused(
            &virtax_machine::proto::NotASignal { signal },
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod stop_signal_tests;

/// The disks a machine to be made, or a device to be plugged, is given: the
/// one it starts from and each block's.
fn disks_given<'a>(
    start: Option<&'a virtax_machine::proto::Start>,
    kinds: &'a [device::Kind],
) -> impl Iterator<Item = &'a str> {
    let from = start
        .and_then(|start| start.from.as_ref())
        .map(|from| match from {
            start::From::Oci(oci) => oci.disk.as_str(),
            start::From::Efi(efi) => efi.disk.as_str(),
            start::From::Point(point) => point.disk.as_str(),
        });
    from.into_iter()
        .chain(kinds.iter().filter_map(|kind| match kind {
            device::Kind::Block(block) => Some(block.disk.as_str()),
            device::Kind::Net(_) => None,
        }))
}

/// A machine made, or a block plugged, over a disk a worker still holds for
/// the machine it was taken from, refused as the request comes in
/// ([`virtax_cluster::apply::held_for_another`]): below the rules that judge
/// it at the change too, apply gives such a disk as every build before did,
/// so the refusal is this node's own.
fn not_held_for_another(
    state: &virtax_cluster::state::State,
    start: Option<&virtax_machine::proto::Start>,
    kinds: &[device::Kind],
) -> Result<(), Status> {
    if let Some(refusal) = disks_given(start, kinds)
        .find_map(|disk| virtax_cluster::apply::held_for_another(state, disk))
    {
        return Err(crate::failure::refused(&refusal));
    }
    match disks_given(start, kinds).find_map(|disk| virtax_cluster::apply::lost::lost(state, disk))
    {
        Some(refusal) => Err(crate::failure::refused(&refusal)),
        None => Ok(()),
    }
}

/// A machine one of whose disks its worker said is lost, refused before
/// anything is proposed as the change refuses it from the twelfth rules: it
/// is not started, woken or captured.
fn machine_not_lost(state: &virtax_cluster::state::State, machine: &str) -> Result<(), Status> {
    match virtax_cluster::apply::lost::of_machine(state, machine) {
        Some(refusal) => Err(crate::failure::refused(&refusal)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod held_for_another_tests;

/// A machine to be made from a point over a disk that is not the point's own
/// for its block, refused as the request comes in
/// ([`virtax_cluster::apply::point_disks_refused`]): below the rules that
/// judge it at the change too, apply makes such a machine as every build
/// before did, so the refusal is this node's own, before anything is
/// proposed.
fn own_disks(
    state: &virtax_cluster::state::State,
    start: Option<&virtax_machine::proto::Start>,
    kinds: &[device::Kind],
) -> Result<(), Status> {
    let Some(start::From::Point(from)) = start.and_then(|start| start.from.as_ref()) else {
        return Ok(());
    };
    let blocks = kinds.iter().filter_map(|kind| match kind {
        device::Kind::Block(block) => Some((block.name.as_str(), block.disk.as_str())),
        device::Kind::Net(_) => None,
    });
    match virtax_cluster::apply::point_disks_refused(state, &from.point, &from.disk, blocks) {
        Some(refusal) => Err(crate::failure::of_refusal(refusal)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod own_disks_tests;

/// This node's copy of the state, to make a machine from: when it is made
/// from a point the copy does not hold, the copy once it holds every change
/// agreed before the create came, so that a point captured through another
/// control node a moment before gives its blocks' places. A point still not
/// held then is one the cluster answers as no such point.
pub(crate) async fn holding_the_point(
    agrees: &impl Agrees,
    start: Option<&Start>,
) -> Result<std::sync::Arc<virtax_cluster::state::State>, Status> {
    let state = agrees.state();
    let Some(start::From::Point(from)) = start.and_then(|start| start.from.as_ref()) else {
        return Ok(state);
    };
    if state
        .table::<virtax_cluster::state::Points>()
        .get(&from.point)
        .is_some()
    {
        return Ok(state);
    }
    agrees.caught_up().await?;
    Ok(agrees.state())
}

/// The devices of a machine made from a point, each block given without a
/// place at the place the point's block of that name had. A block given with
/// a place, an empty one too, keeps it; so does every device of a machine
/// not made from a point.
fn at_the_point_s_places(
    state: &virtax_cluster::state::State,
    start: Option<&Start>,
    mut devices: Vec<NewDevice>,
) -> Vec<NewDevice> {
    let Some(start::From::Point(from)) = start.and_then(|start| start.from.as_ref()) else {
        return devices;
    };
    let Some(point) = state
        .table::<virtax_cluster::state::Points>()
        .get(&from.point)
    else {
        return devices;
    };
    let place_of = |name: &str| {
        point
            .shape
            .iter()
            .flat_map(|shape| &shape.devices)
            .find_map(|device| match &device.kind {
                Some(device::Kind::Block(theirs)) if theirs.name == name => theirs.mount_at.clone(),
                _ => None,
            })
    };
    for device in &mut devices {
        if let Some(new_device::Kind::Block(block)) = &mut device.kind
            && block.mount_at.is_none()
        {
            block.mount_at = place_of(&block.name);
        }
    }
    devices
}

#[cfg(test)]
mod point_places_tests;

/// A machine to be made from a point whose environment names a secret or a
/// store that is gone, refused as the request comes in, as one that names
/// it itself is ([`virtax_cluster::apply::point_secrets_refused`]): below
/// the rules that judge it at the change too, apply makes such a machine as
/// every build before did, so the refusal is this node's own.
fn point_secrets(
    state: &virtax_cluster::state::State,
    start: Option<&virtax_machine::proto::Start>,
) -> Result<(), Status> {
    let Some(start::From::Point(from)) = start.and_then(|start| start.from.as_ref()) else {
        return Ok(());
    };
    match virtax_cluster::apply::point_secrets_refused(state, &from.point) {
        Some(refusal) => Err(crate::failure::of_refusal(refusal)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod lost_tests;
#[cfg(test)]
mod point_secrets_tests;
#[cfg(test)]
mod start_secrets_tests;
