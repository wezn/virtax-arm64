use std::io::{IsTerminal, Write as _};

use clap::{Args, Subcommand, ValueEnum};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax::{CalledOff, Device, Ended, Machine as Placed, Wanted};
use virtax_client::api::machine as api;

use crate::Ran;
use crate::arrive;
use crate::cluster::interruptible;
use crate::completion::{self, Thing};
use crate::cx::Cx;
use crate::failure::Failure;
use crate::files::Fs;
use crate::inside::{self, Call, Env, Exec, GuestServices, INTERRUPTED, Logs, Raw, Tunnel};
use crate::json::{self, Json};
use crate::making::{self, Kind, Making, Start, described, filtered, redescribed};
use crate::out::{self, Item, Passed, Shown, Side, Status, Table, View};
use crate::shown;
use crate::words::{
    self, Action, Describe, Filter, Inner, Ports, Protocol, Redescribe, Rule, Services,
};

#[derive(Subcommand)]
pub enum Machine {
    #[command(about = "Create a machine and start it")]
    Create(Box<Create>),
    #[command(about = "Show a machine")]
    Get(Id),
    #[command(about = "List machines")]
    List(List),
    #[command(about = "Change a machine's name, labels or tags")]
    Update(Update),
    #[command(
        about = "Remove a stopped or hibernated machine; its disks stay unless --disks says otherwise"
    )]
    Remove(Remove),
    #[command(about = "Start a stopped machine")]
    Start(Lifecycled),
    #[command(about = "Stop a machine: it loses its memory and keeps its disks")]
    Stop(Stop),
    #[command(about = "Pause a running machine, keeping its memory")]
    Pause(Lifecycled),
    #[command(about = "Resume a paused machine")]
    Resume(Lifecycled),
    #[command(
        about = "Hibernate a running or paused machine: its memory is put away and it stops using a worker"
    )]
    Hibernate(Lifecycled),
    #[command(about = "Wake a hibernated machine where it left off")]
    Wake(Lifecycled),
    #[command(
        about = "Wait until a machine is in a phase, such as stopped once its command has ended"
    )]
    Wait(Wait),
    #[command(about = "Capture a point: the machine's memory and disks at one instant")]
    Capture(Capture),
    #[command(about = "Move a running machine to another worker without stopping it")]
    Move(Move),
    #[command(about = "Bring back a machine that was moved to a worker which has not run it")]
    Back(Back),
    #[command(about = "Change how many processors and how much memory a running machine has")]
    Resize(Resize),
    #[command(about = "Give a machine one more disk or net")]
    Plug(Plug),
    #[command(about = "Take a disk or a net away from a machine; the disk stays")]
    Unplug(Unplug),
    #[command(about = "Say what a machine may send to the outside through one of its nets")]
    Egress(Egress),
    #[command(
        about = "Say the names other machines on the same network find one of a machine's nets by"
    )]
    Names(Names),
    #[command(about = "Connect to a running machine's serial port")]
    Console(Id),
    #[command(about = "Run a command inside a running machine")]
    Exec(Exec),
    #[command(about = "Show what a machine's command has written")]
    Logs(Logs),
    #[command(about = "Connect to a port inside a machine, over its own channel, without a net")]
    Tunnel(Tunnel),
    #[command(
        about = "The files inside a running machine, as the machine's user sees them",
        subcommand
    )]
    Fs(Fs),
    #[command(about = "Call an operation of a guest service the machine has")]
    Call(Call),
    #[command(
        about = "Set a machine's variables and secret files; what starts from then on gets them"
    )]
    Env(Env),
    #[command(about = "Set the guest services a machine has, each with its config")]
    Services(GuestServices),
}

#[derive(Clone, Copy, Debug)]
enum Lifecycle {
    Start,
    Pause,
    Resume,
    Hibernate,
    Wake,
}

impl Machine {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        match self {
            Self::Create(command) => command.run(cx).await,
            Self::Get(id) => get(id, cx).await,
            Self::List(command) => command.run(cx).await,
            Self::Update(command) => command.run(cx).await,
            Self::Remove(command) => remove(command, cx).await,
            Self::Start(id) => lifecycle(Lifecycle::Start, id, cx).await,
            Self::Stop(command) => command.run(cx).await,
            Self::Pause(id) => lifecycle(Lifecycle::Pause, id, cx).await,
            Self::Resume(id) => lifecycle(Lifecycle::Resume, id, cx).await,
            Self::Hibernate(id) => lifecycle(Lifecycle::Hibernate, id, cx).await,
            Self::Wake(id) => lifecycle(Lifecycle::Wake, id, cx).await,
            Self::Wait(command) => command.run(cx).await,
            Self::Capture(command) => command.run(cx).await,
            Self::Move(command) => command.run(cx).await,
            Self::Back(command) => command.run(cx).await,
            Self::Resize(command) => command.run(cx).await,
            Self::Plug(command) => command.run(cx).await,
            Self::Unplug(command) => command.run(cx).await,
            Self::Egress(command) => command.run(cx).await,
            Self::Names(command) => command.run(cx).await,
            Self::Console(id) => console(id, cx).await,
            Self::Exec(command) => command.run(cx).await,
            Self::Logs(command) => command.run(cx).await,
            Self::Tunnel(command) => command.run(cx).await,
            Self::Fs(command) => command.run(cx).await,
            Self::Call(command) => command.run(cx).await,
            Self::Env(command) => command.run(cx).await,
            Self::Services(command) => command.run(cx).await,
        }
    }
}

pub fn answer(value: &impl serde::Serialize) -> Json {
    serde_json::to_value(value).map_or_else(|_| Json::from(serde_json::Value::Null), Json::from)
}

fn phase(machine: &Placed) -> String {
    if machine.phase == machine.wanted {
        machine.phase.to_string()
    } else {
        format!("{} → {}", machine.phase, machine.wanted)
    }
}

fn rule_word(rule: &virtax::Rule) -> Rule {
    let action = match rule.action {
        virtax::Action::Deny => Action::Deny,
        _ => Action::Allow,
    };
    let protocol = rule.protocol.map(|protocol| match protocol {
        virtax::Protocol::Udp => Protocol::Udp,
        virtax::Protocol::Icmp => Protocol::Icmp,
        _ => Protocol::Tcp,
    });
    let ports = rule
        .ports
        .iter()
        .map(|ports| match *ports {
            virtax::Ports::One(port) => Ports::One(port),
            virtax::Ports::Span(from, to) => Ports::Span(from, to),
        })
        .collect();
    Rule {
        action,
        block: rule.to.clone(),
        protocol,
        ports,
    }
}

pub fn egress_shown(egress: &virtax::Egress) -> String {
    let shown = match egress {
        virtax::Egress::Everything => shown::Egress::Everything,
        virtax::Egress::Nothing => shown::Egress::Nothing,
        virtax::Egress::Rules(rules) => shown::Egress::Rules(rules.iter().map(rule_word).collect()),
    };
    shown::egress(&shown)
}

fn devices(machine: &Placed) -> Vec<String> {
    machine
        .shape
        .devices
        .iter()
        .map(|device| match device {
            Device::Block(block) => {
                let mut parts = vec![block.name.as_str(), "block", block.disk.as_str()];
                parts.extend(block.mount_at.as_deref());
                parts
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("  ")
            }
            Device::Net(net) => {
                let out = format!("out: {}", egress_shown(&net.egress));
                let names = if net.names.is_empty() {
                    String::new()
                } else {
                    format!("names: {}", net.names.join(", "))
                };
                let mut parts = vec![net.name.as_str(), "net", net.network.as_str()];
                parts.extend(net.address.as_deref());
                parts.push(&out);
                parts.push(&names);
                parts
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("  ")
            }
        })
        .collect()
}

fn device_names(machine: &Placed) -> String {
    machine
        .shape
        .devices
        .iter()
        .map(|device| device.name().to_owned())
        .collect::<Vec<_>>()
        .join(", ")
}

fn secret_word(secret: &virtax::SecretRef) -> String {
    shown::secret_word(&words::SecretRef {
        store: secret.store.to_string(),
        name: secret.name.clone(),
    })
}

fn variables(environment: &virtax::Environment) -> Vec<String> {
    environment
        .env
        .iter()
        .map(|(name, value)| match value {
            virtax::EnvValue::Text(value) => format!("{name}={value}"),
            virtax::EnvValue::Secret(secret) => format!("{name} from {}", secret_word(secret)),
        })
        .collect()
}

fn present(text: String) -> Shown {
    if text.is_empty() {
        Shown::None
    } else {
        Shown::One(text)
    }
}

pub fn moment(at: Option<std::time::SystemTime>) -> Option<jiff::Timestamp> {
    jiff::Timestamp::try_from(at?).ok()
}

fn called_off(off: &CalledOff) -> String {
    let at = moment(off.at).map_or_else(String::new, shown::when);
    format!("{}, {at}: {}", off.doing, off.why)
}

fn strings<T: ToString>(things: &[T]) -> Vec<String> {
    things.iter().map(ToString::to_string).collect()
}

pub fn machine_item(machine: &Placed) -> View {
    let shape = &machine.shape;
    let inside = machine.inside.as_ref();
    let run = inside.map(|inside| &inside.run);
    let environment = inside.map(|inside| &inside.environment);
    let processors = match &shape.most {
        Some(most) => format!(
            "{} of at most {}",
            shape.cpus,
            most.cpus.unwrap_or_default()
        ),
        None => shape.cpus.to_string(),
    };
    let memory = match &shape.most {
        Some(most) => format!(
            "{} of at most {}",
            shown::bytes(shape.memory.get()),
            shown::bytes(most.memory.map(virtax::Bytes::get).unwrap_or_default())
        ),
        None => shown::bytes(shape.memory.get()),
    };
    let command = run.map_or(Shown::None, |run| {
        present(
            run.command
                .iter()
                .chain(&run.args)
                .cloned()
                .collect::<Vec<_>>()
                .join(" "),
        )
    });
    let ended = machine.ended.as_ref().map(|ended| match ended {
        Ended::Code(code) => format!("with code {code}"),
        Ended::Signal(signal) => format!("by signal {signal}"),
    });
    View::Item(Item {
        fields: vec![
            ("ID", machine.id.to_string().into()),
            ("Name", present(machine.name.clone())),
            ("Kind", shape.kind.as_str().into()),
            (
                "Architecture",
                machine.needs.architecture.to_string().into(),
            ),
            (
                "Interrupt controller",
                machine
                    .needs
                    .interrupt_controller
                    .map(|controller| controller.to_string())
                    .into(),
            ),
            ("Phase", phase(machine).into()),
            ("Waiting for", machine.waiting.clone().into()),
            (
                "Called off",
                machine.called_off.as_ref().map(called_off).into(),
            ),
            (
                "Worker",
                machine.on.as_ref().map(ToString::to_string).into(),
            ),
            (
                "Moving to",
                machine.moving.as_ref().map(ToString::to_string).into(),
            ),
            ("Processors", processors.into()),
            ("Memory", memory.into()),
            ("Devices", devices(machine).into()),
            ("Command", command),
            ("Workdir", run.and_then(|run| run.workdir.clone()).into()),
            ("User", run.and_then(|run| run.user.clone()).into()),
            (
                "When it ends",
                run.and_then(|run| run.when_it_ends.map(|when| when.as_str().to_owned()))
                    .into(),
            ),
            (
                "Stop signal",
                run.and_then(|run| run.stop_signal.clone()).into(),
            ),
            ("Ended", ended.into()),
            (
                "Variables",
                environment.map(variables).unwrap_or_default().into(),
            ),
            (
                "Variables from",
                environment
                    .map(|environment| strings(&environment.env_from))
                    .unwrap_or_default()
                    .into(),
            ),
            (
                "Secret files",
                environment
                    .map(|environment| {
                        environment
                            .files
                            .iter()
                            .map(|file| format!("{} from {}", file.path, secret_word(&file.secret)))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
                    .into(),
            ),
            (
                "Services",
                inside
                    .map(|inside| {
                        inside
                            .services
                            .iter()
                            .map(|used| used.service.clone())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
                    .into(),
            ),
            ("Labels", shown::labelled(&machine.labels).into()),
            ("Tags", machine.tags.clone().into()),
        ],
    })
}

pub fn point_item(point: &virtax::Point) -> View {
    View::Item(Item {
        fields: vec![
            ("ID", point.id.to_string().into()),
            ("Name", present(point.name.clone())),
            ("Machine", point.of.to_string().into()),
            (
                "Ready",
                shown::yes(matches!(point.state, virtax::PointState::Ready)).into(),
            ),
            ("Kind", point.shape.kind.as_str().into()),
            ("Architecture", point.needs.architecture.to_string().into()),
            (
                "Interrupt controller",
                point
                    .needs
                    .interrupt_controller
                    .map(|controller| controller.to_string())
                    .into(),
            ),
            ("Processors", point.shape.cpus.to_string().into()),
            ("Memory", shown::bytes(point.shape.memory.get()).into()),
            (
                "Disks",
                point
                    .disks
                    .iter()
                    .map(|disk| format!("{}  {}", disk.name, disk.disk))
                    .collect::<Vec<_>>()
                    .into(),
            ),
            ("Labels", shown::labelled(&point.labels).into()),
            ("Tags", point.tags.clone().into()),
        ],
    })
}

fn becomes(doing: &str, wanted: &Wanted) -> View {
    View::Text(format!("{doing} machine {}", wanted.machine))
}

fn placed_answer(cx: &Cx, machine: &Placed, view: View) -> Ran {
    cx.out.answer(answer(machine), view);
    Ok(0)
}

#[derive(Args)]
pub struct Id {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
}

#[derive(Args)]
pub struct Create {
    #[arg(
        help = "the boot disk: for an oci machine a disk made from an image, for an efi machine a disk that holds a system, and with --point a disk of the point",
        add = completion::thing(Thing::Disk)
    )]
    pub disk: String,
    #[arg(
        help = "the arguments for the command, in place of the image's own; put -- before them when one starts with -"
    )]
    pub args: Vec<String>,
    #[command(flatten)]
    pub making: Making,
    #[command(flatten)]
    pub inner: Inner,
    #[command(flatten)]
    pub services: Services,
    #[command(flatten)]
    pub describe: Describe,
    #[command(flatten)]
    pub waits: Waits,
}

macro_rules! with_devices {
    ($builder:expr, $devices:expr, $on:expr) => {{
        let mut builder = $builder;
        for device in $devices {
            builder = match device {
                Device::Block(block) => builder.block(block),
                Device::Net(net) => builder.net(net),
            };
        }
        if let Some(on) = $on {
            builder = builder.on(on);
        }
        builder
    }};
}

impl Create {
    async fn made(
        &self,
        client: &virtax::Client,
        start: Start,
        devices: Vec<Device>,
    ) -> Result<Placed, Failure> {
        let on = self.making.on.clone();
        let machines = client.machines();
        let made = match start {
            Start::Oci {
                disk,
                size,
                inside,
                interrupt_controller,
            } => {
                let mut builder = machines
                    .create_oci(disk, size)
                    .command(inside.run.command)
                    .args(inside.run.args);
                if let Some(controller) = interrupt_controller {
                    builder = builder.interrupt_controller(controller);
                }
                if let Some(workdir) = inside.run.workdir {
                    builder = builder.workdir(workdir);
                }
                if let Some(user) = inside.run.user {
                    builder = builder.user(user);
                }
                if let Some(when) = inside.run.when_it_ends {
                    builder = builder.when_it_ends(when);
                }
                if let Some(signal) = inside.run.stop_signal {
                    builder = builder.stop_signal(signal);
                }
                for (name, value) in inside.environment.env {
                    builder = builder.env(name, value);
                }
                for store in inside.environment.env_from {
                    builder = builder.env_from(store);
                }
                for file in inside.environment.files {
                    builder = builder.file(file);
                }
                for service in inside.services {
                    builder = builder.service(service);
                }
                let builder = with_devices!(described!(builder, &self.describe), devices, on);
                builder.await?
            }
            Start::Efi {
                disk,
                size,
                architecture,
            } => {
                let mut builder = machines.create_efi(disk, size);
                if let Some(architecture) = architecture {
                    builder = builder.architecture(architecture);
                }
                with_devices!(described!(builder, &self.describe), devices, on).await?
            }
            Start::Point { point, disk } => {
                let builder = machines.create_from_point(point, disk);
                with_devices!(described!(builder, &self.describe), devices, on).await?
            }
        };
        Ok(made)
    }

    async fn run(self, cx: &mut Cx) -> Ran {
        let start = self
            .making
            .start(&self.disk, &self.args, &self.inner, &self.services)?;
        let devices = self.making.devices()?;
        let out = cx.out;
        let client = cx.client().await?.clone();
        let following = match self.waits.wait {
            true => Some(arrive::follow_all(&client).await?),
            false => None,
        };
        let made = self.made(&client, start, devices).await?;
        let Some(following) = following else {
            return placed_answer(cx, &made, machine_item(&made));
        };
        let saying = format!("Creating machine {}", made.id);
        let until = arrive::Until::Phase(virtax::Phase::Running);
        match interruptible(following.of(made.id.as_str()).until(out, &saying, until)).await {
            Some(arrived) => {
                let running = arrived?.0;
                placed_answer(cx, &running, machine_item(&running))
            }
            None => Ok(INTERRUPTED),
        }
    }
}

#[derive(Args)]
pub struct Wait {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(
        value_enum,
        help = "the phase waited for: stopped, running, paused or hibernated"
    )]
    pub phase: Phase,
}

impl Wait {
    async fn run(self, cx: &mut Cx) -> Ran {
        let handle = cx.client().await?.machine(self.machine.clone());
        cx.out.status(
            Status::Doing,
            &format!(
                "Waiting for the machine {} to be {}…",
                self.machine,
                self.phase.sdk()
            ),
        );
        let Some(waited) = crate::cluster::interruptible(handle.until(self.phase.sdk())).await
        else {
            return Ok(INTERRUPTED);
        };
        let machine = waited?;
        placed_answer(cx, &machine, machine_item(&machine))
    }
}

async fn get(id: Id, cx: &mut Cx) -> Ran {
    let machine = cx.client().await?.machines().get(id.machine).await?;
    placed_answer(cx, &machine, machine_item(&machine))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Phase {
    Stopped,
    Running,
    Paused,
    Hibernated,
}

impl Phase {
    fn sdk(self) -> virtax::Phase {
        match self {
            Self::Stopped => virtax::Phase::Stopped,
            Self::Running => virtax::Phase::Running,
            Self::Paused => virtax::Phase::Paused,
            Self::Hibernated => virtax::Phase::Hibernated,
        }
    }
}

#[derive(Args)]
pub struct List {
    #[command(flatten)]
    pub filter: Filter,
    #[arg(long, help = "only those on this worker", add = completion::thing(Thing::Node))]
    pub on: Option<String>,
    #[arg(
        long,
        value_enum,
        help = "only those in this phase: stopped, running, paused or hibernated"
    )]
    pub phase: Option<Phase>,
    #[arg(long, value_enum, help = "only those of this kind: oci or efi")]
    pub kind: Option<Kind>,
    #[arg(long, help = "only those with a net on this network", add = completion::thing(Thing::Network))]
    pub network: Option<String>,
    #[arg(long, help = "only those that have this disk", add = completion::thing(Thing::Disk))]
    pub disk: Option<String>,
}

pub fn machine_table(machines: &[Placed]) -> View {
    let rows = machines
        .iter()
        .map(|machine| {
            vec![
                machine.id.to_string().into(),
                present(machine.name.clone()),
                machine.shape.kind.as_str().into(),
                phase(machine).into(),
                machine.shape.cpus.to_string().into(),
                shown::bytes(machine.shape.memory.get()).into(),
                machine.on.as_ref().map(ToString::to_string).into(),
            ]
        })
        .collect();
    View::Table(Table {
        headings: vec!["ID", "NAME", "KIND", "PHASE", "CPUS", "MEMORY", "WORKER"],
        rows,
        empty: "No machines.",
    })
}

impl List {
    async fn run(self, cx: &mut Cx) -> Ran {
        let mut list = filtered!(cx.client().await?.machines().list(), &self.filter);
        if let Some(on) = self.on {
            list = list.on(on);
        }
        if let Some(phase) = self.phase {
            list = list.phase(phase.sdk());
        }
        if let Some(kind) = self.kind {
            list = list.kind(making::kind(kind));
        }
        if let Some(network) = self.network {
            list = list.network(network);
        }
        if let Some(disk) = self.disk {
            list = list.disk(disk);
        }
        let machines = list.await?;
        cx.out.answer(
            Json::from(serde_json::json!({ "machines": answer(&machines).value() })),
            machine_table(&machines),
        );
        Ok(0)
    }
}

#[derive(Args)]
pub struct Update {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[command(flatten)]
    pub redescribe: Redescribe,
}

impl Update {
    async fn run(self, cx: &mut Cx) -> Ran {
        let update = cx.client().await?.machine(self.machine).update();
        let machine = redescribed!(update, &self.redescribe).await?;
        placed_answer(cx, &machine, machine_item(&machine))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum DisksToo {
    #[value(help = "its boot disk")]
    Boot,
    #[value(help = "every disk it has")]
    All,
}

#[derive(Args)]
pub struct Remove {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(
        long,
        value_enum,
        help = "remove its disks too: boot for its boot disk, all for every disk it has; none, unless given"
    )]
    pub disks: Option<DisksToo>,
}

async fn remove(command: Remove, cx: &mut Cx) -> Ran {
    let remove = cx.client().await?.machine(command.machine).remove();
    let removed = match command.disks {
        None => remove.await?,
        Some(DisksToo::Boot) => remove.disks(virtax::RemoveDisks::Boot).await?,
        Some(DisksToo::All) => remove.disks(virtax::RemoveDisks::All).await?,
    };
    let joined = |disks: &[virtax::DiskId]| {
        disks
            .iter()
            .map(virtax::DiskId::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut lines = vec![format!("Removed the machine {}.", removed.removed)];
    if !removed.disks.is_empty() {
        lines.push(format!("Removed its disks {}.", joined(&removed.disks)));
    }
    if !removed.left.is_empty() {
        lines.push(format!("Its disks stay: {}.", joined(&removed.left)));
    }
    let as_strs = |disks: &[virtax::DiskId]| -> Vec<String> {
        disks.iter().map(|disk| disk.as_str().to_owned()).collect()
    };
    cx.out.answer(
        Json::from(serde_json::json!({
            "removed": removed.removed.as_str(),
            "disks": as_strs(&removed.disks),
            "left": as_strs(&removed.left),
        })),
        View::Text(lines.join("\n")),
    );
    Ok(0)
}

fn wanted_answer(cx: &Cx, doing: &str, wanted: &Wanted) -> Ran {
    cx.out.answer(answer(wanted), becomes(doing, wanted));
    Ok(0)
}

#[derive(Args)]
pub struct Waits {
    #[arg(long, help = "wait until it is done")]
    pub wait: bool,
}

#[derive(Args)]
pub struct Lifecycled {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[command(flatten)]
    pub waits: Waits,
}

async fn lifecycle(lifecycle: Lifecycle, id: Lifecycled, cx: &mut Cx) -> Ran {
    let client = cx.client().await?.clone();
    let following = match id.waits.wait {
        true => Some(arrive::follow(&client, &id.machine).await?),
        false => None,
    };
    let machine = client.machine(id.machine);
    let (doing, asked) = match lifecycle {
        Lifecycle::Start => ("Starting", machine.start()),
        Lifecycle::Pause => ("Pausing", machine.pause()),
        Lifecycle::Resume => ("Resuming", machine.resume()),
        Lifecycle::Hibernate => ("Hibernating", machine.hibernate()),
        Lifecycle::Wake => ("Waking", machine.wake()),
    };
    let wanted = asked.await?;
    match following {
        Some(following) => waited(cx, following, doing, &wanted).await,
        None => wanted_answer(cx, doing, &wanted),
    }
}

async fn waited(cx: &mut Cx, following: arrive::Following, doing: &str, wanted: &Wanted) -> Ran {
    let out = cx.out;
    let saying = format!("{doing} machine {}", wanted.machine);
    let until = arrive::Until::Phase(wanted.wanted);
    match interruptible(following.until(out, &saying, until)).await {
        Some(arrived) => {
            let arrived = arrived?;
            out.answer(arrived.json(), arrived.phase_view());
            Ok(0)
        }
        None => Ok(INTERRUPTED),
    }
}

#[derive(Args)]
pub struct Stop {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(long, help = "end it at once, without asking it to shut down")]
    pub force: bool,
    #[arg(
        long,
        value_parser = words::span,
        help = "how long it has to shut down before it is ended; 10s unless given"
    )]
    pub grace: Option<u64>,
    #[command(flatten)]
    pub waits: Waits,
}

impl Stop {
    async fn run(self, cx: &mut Cx) -> Ran {
        let client = cx.client().await?.clone();
        let following = match self.waits.wait {
            true => Some(arrive::follow(&client, &self.machine).await?),
            false => None,
        };
        let mut stop = client.machine(self.machine).stop();
        if self.force {
            stop = stop.force();
        }
        if let Some(grace) = self.grace {
            stop = stop.grace(std::time::Duration::from_secs(grace));
        }
        let wanted = stop.await?;
        match following {
            Some(following) => waited(cx, following, "Stopping", &wanted).await,
            None => wanted_answer(cx, "Stopping", &wanted),
        }
    }
}

#[derive(Args)]
pub struct Capture {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[command(flatten)]
    pub describe: Describe,
}

impl Capture {
    async fn run(self, cx: &mut Cx) -> Ran {
        let capture = cx.client().await?.machine(self.machine).capture();
        let point = described!(capture, &self.describe).await?;
        cx.out.answer(answer(&point), point_item(&point));
        Ok(0)
    }
}

#[derive(Args)]
pub struct Back {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(
        long,
        help = "the worker it moved to is down or cut off, and you have made sure it does not run the machine"
    )]
    pub silent: bool,
}

impl Back {
    async fn run(self, cx: &mut Cx) -> Ran {
        let client = cx.client().await?.clone();
        let mut back = client.machine(self.machine).back();
        if self.silent {
            back = back.silent();
        }
        let machine = back.await?;
        let on = machine.on.clone().map(String::from).unwrap_or_default();
        let view = View::Text(format!("The machine {} is on {on} again.", machine.id));
        placed_answer(cx, &machine, view)
    }
}

#[derive(Args)]
pub struct Move {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(
        long,
        help = "the worker; the one the cluster picks, unless given",
        add = completion::thing(Thing::Node)
    )]
    pub to: Option<String>,
    #[arg(
        long,
        value_parser = words::brief,
        help = "the longest the machine may be held still for the switch, such as 50ms; what the cluster is set to, unless given"
    )]
    pub held_still_at_most: Option<std::time::Duration>,
    #[command(flatten)]
    pub waits: Waits,
}

impl Move {
    async fn run(self, cx: &mut Cx) -> Ran {
        let out = cx.out;
        let client = cx.client().await?.clone();
        let following = match self.waits.wait {
            true => Some(arrive::follow(&client, &self.machine).await?),
            false => None,
        };
        let mut moving = client.machine(self.machine).move_();
        if let Some(to) = self.to {
            moving = moving.to(to);
        }
        if let Some(span) = self.held_still_at_most {
            moving = moving.held_still_at_most(span);
        }
        let machine = moving.await?;
        let Some(following) = following else {
            let view = View::Text(format!("The machine {} is moving.", machine.id));
            return placed_answer(cx, &machine, view);
        };
        let saying = format!("Moving machine {}", machine.id);
        let until = arrive::Until::Moved {
            from: machine.moving.as_ref().and(machine.on.clone()),
            to: machine.moving.clone(),
        };
        match interruptible(following.until(out, &saying, until)).await {
            Some(arrived) => {
                let arrived = arrived?;
                out.answer(arrived.json(), arrived.on_view());
                Ok(0)
            }
            None => Ok(INTERRUPTED),
        }
    }
}

#[derive(Args)]
pub struct Resize {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(long, help = "how many processors")]
    pub cpus: Option<u32>,
    #[arg(long, value_parser = words::size, help = "how much memory, such as 4G")]
    pub memory: Option<u64>,
}

impl Resize {
    async fn run(self, cx: &mut Cx) -> Ran {
        let mut resize = cx.client().await?.machine(self.machine).resize();
        if let Some(cpus) = self.cpus {
            resize = resize.cpus(cpus);
        }
        if let Some(memory) = self.memory {
            resize = resize.memory(virtax::Bytes::new(memory));
        }
        let machine = resize.await?;
        let view = View::Text(format!(
            "The machine {} has {} and {} of memory.",
            machine.id,
            shown::processors(u64::from(machine.shape.cpus)),
            shown::bytes(machine.shape.memory.get())
        ));
        placed_answer(cx, &machine, view)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum DeviceKind {
    #[value(help = "a disk")]
    Block,
    #[value(help = "a net")]
    Net,
}

#[derive(Args)]
pub struct Plug {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(value_enum, help = "block, for a disk, or net")]
    pub kind: DeviceKind,
    #[arg(help = "the name the machine knows the device by, such as data or eth1")]
    pub name: String,
    #[arg(help = "the disk, for a block, or the network, for a net")]
    pub thing: String,
    #[arg(
        long,
        help = "for a block of an oci machine: where to mount the disk's file system inside"
    )]
    pub mount: Option<String>,
    #[arg(
        long,
        help = "for a net: the address it has; one is picked, unless given"
    )]
    pub address: Option<String>,
    #[arg(
        long = "known-as",
        value_name = "NAME",
        help = "for a net: a name other machines on the same network find it by; give it once for each"
    )]
    pub known_as: Vec<String>,
    #[arg(long, help = "for a net: let nothing out")]
    pub none: bool,
    #[arg(
        long,
        value_parser = words::rule,
        help = "for a net: a rule for what it may send out; give it once for each, in the order they are tried. What no rule matches is let out"
    )]
    pub rule: Vec<Rule>,
}

fn has_devices(machine: &Placed) -> View {
    View::Text(format!(
        "The machine {} has {}.",
        machine.id,
        device_names(machine)
    ))
}

impl Plug {
    fn for_the_other_kind(&self) -> Option<&'static str> {
        match self.kind {
            DeviceKind::Block => [
                (self.address.is_some(), "--address is for a net"),
                (!self.known_as.is_empty(), "--known-as is for a net"),
                (self.none, "--none is for a net"),
                (!self.rule.is_empty(), "--rule is for a net"),
            ]
            .into_iter()
            .find_map(|(given, refused)| given.then_some(refused)),
            DeviceKind::Net => self.mount.is_some().then_some("--mount is for a block"),
        }
    }

    async fn run(self, cx: &mut Cx) -> Ran {
        if let Some(refused) = self.for_the_other_kind() {
            return Err(Failure::invalid(refused));
        }
        if self.none && !self.rule.is_empty() {
            return Err(Failure::invalid("give --none or --rule, not both"));
        }
        let egress = if self.none {
            Some(virtax::Egress::Nothing)
        } else if self.rule.is_empty() {
            None
        } else {
            Some(virtax::Egress::Rules(
                self.rule.iter().map(making::rule).collect(),
            ))
        };
        let device = match self.kind {
            DeviceKind::Block => Device::Block(making::block(&words::BlockDevice {
                name: self.name,
                disk: self.thing,
                mount_at: self.mount,
            })),
            DeviceKind::Net => {
                let mut net = making::net(&words::NetDevice {
                    name: self.name,
                    network: self.thing,
                    address: self.address,
                });
                for name in self.known_as {
                    net = net.found_as(name);
                }
                if let Some(egress) = egress {
                    net = net.egress(egress);
                }
                Device::Net(net)
            }
        };
        let machine = cx
            .client()
            .await?
            .machine(self.machine)
            .plug(device)
            .await?;
        placed_answer(cx, &machine, has_devices(&machine))
    }
}

#[derive(Args)]
pub struct Unplug {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "the device's name", add = completion::device_name())]
    pub name: String,
}

impl Unplug {
    async fn run(self, cx: &mut Cx) -> Ran {
        let machine = cx
            .client()
            .await?
            .machine(self.machine)
            .unplug(&self.name)
            .await?;
        placed_answer(cx, &machine, has_devices(&machine))
    }
}

#[derive(Args)]
pub struct Egress {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "the net", add = completion::device_name())]
    pub net: String,
    #[arg(long, help = "let everything out")]
    pub all: bool,
    #[arg(long, help = "let nothing out")]
    pub none: bool,
    #[arg(
        long,
        value_parser = words::rule,
        help = "a rule; give it once for each, in the order they are tried. What no rule matches is let out"
    )]
    pub rule: Vec<Rule>,
}

impl Egress {
    fn egress(&self) -> Result<virtax::Egress, Failure> {
        Ok(match (self.all, self.none, self.rule.is_empty()) {
            (true, false, true) => virtax::Egress::Everything,
            (false, true, true) => virtax::Egress::Nothing,
            (false, false, false) => {
                virtax::Egress::Rules(self.rule.iter().map(making::rule).collect())
            }
            _ => {
                return Err(Failure::invalid(
                    "give exactly one of --all, --none and --rule",
                ));
            }
        })
    }

    async fn run(self, cx: &mut Cx) -> Ran {
        let egress = self.egress()?;
        let machine = cx
            .client()
            .await?
            .machine(self.machine)
            .egress(&self.net, egress)
            .await?;
        let nets = machine
            .shape
            .nets()
            .map(|net| format!("{}: {}", net.name, egress_shown(&net.egress)))
            .collect::<Vec<_>>()
            .join("; ");
        let view = View::Text(format!(
            "What the machine {} may send out: {nets}",
            machine.id
        ));
        placed_answer(cx, &machine, view)
    }
}

#[derive(Args)]
pub struct Names {
    #[arg(help = "the machine", add = completion::thing(Thing::Machine))]
    pub machine: String,
    #[arg(help = "the net", add = completion::device_name())]
    pub net: String,
    #[arg(help = "each name, whole, as it is to be asked for; with none, the net has none")]
    pub names: Vec<String>,
}

pub fn names_view(machine: &Placed) -> View {
    let nets = machine
        .shape
        .nets()
        .filter(|net| !net.names.is_empty())
        .map(|net| format!("{}: {}", net.name, net.names.join(", ")))
        .collect::<Vec<_>>();
    View::Text(if nets.is_empty() {
        format!("The machine {} has no names.", machine.id)
    } else {
        format!(
            "The names of the machine {}: {}",
            machine.id,
            nets.join("; ")
        )
    })
}

impl Names {
    async fn run(self, cx: &mut Cx) -> Ran {
        let machine = cx
            .client()
            .await?
            .machine(self.machine)
            .names(&self.net, self.names)
            .await?;
        let view = names_view(&machine);
        placed_answer(cx, &machine, view)
    }
}

const LEAVE: u8 = 0x1d;
const DELIVERED_WITHIN: std::time::Duration = std::time::Duration::from_secs(1);

fn typed(bytes: Vec<u8>) -> api::ConsoleRequest {
    api::ConsoleRequest {
        request: Some(api::console_request::Request::Typed(api::Chunk { bytes })),
    }
}

async fn console(id: Id, cx: &mut Cx) -> Ran {
    let (sender, receiver) = mpsc::channel(16);
    let start = api::ConsoleRequest {
        request: Some(api::console_request::Request::Machine(id.machine.clone())),
    };
    sender
        .send(start)
        .await
        .map_err(|_| Failure::unavailable("the console cannot be reached"))?;
    let mut interrupt = crate::system::Interrupt::listen()?;
    let opened = async {
        Ok(cx
            .control()
            .await?
            .machine
            .console(ReceiverStream::new(receiver))
            .await?
            .into_inner())
    };
    let Some(mut answers) = interrupt.before(opened).await? else {
        return Ok(INTERRUPTED);
    };
    let terminal = std::io::stdin().is_terminal();
    if terminal {
        cx.out.status(
            Status::Doing,
            "Connected to the console of the machine; press Ctrl-] to leave",
        );
    }
    let raw = if terminal { Some(Raw::enter()?) } else { None };
    let mut output = Passed::to(
        Side::Stdout,
        if terminal {
            out::Terminal::Raw
        } else {
            out::Terminal::Kept
        },
    );
    let mut keys = inside::stdin();
    let mut typing = true;
    // What was typed and waits for room in the queue, and whether Ctrl-] came
    // after it. Nothing waits in an arm's body, so what the serial port writes
    // and an interrupt are taken while what is typed waits.
    let mut waiting: Option<(api::ConsoleRequest, bool)> = None;
    loop {
        let mut leave = false;
        tokio::select! {
            key = keys.recv(), if typing && waiting.is_none() => match key {
                Some(bytes) => {
                    let left = terminal.then(|| bytes.iter().position(|byte| *byte == LEAVE)).flatten();
                    let before = left.map_or(bytes.as_slice(), |at| bytes.get(..at).unwrap_or_default());
                    if before.is_empty() {
                        leave = left.is_some();
                    } else {
                        waiting = Some((typed(before.to_vec()), left.is_some()));
                    }
                }
                None => typing = false,
            },
            room = sender.reserve(), if waiting.is_some() => match room {
                Ok(room) => {
                    if let Some((next, then_leave)) = waiting.take() {
                        room.send(next);
                        leave = then_leave;
                    }
                }
                Err(_) => {
                    waiting = None;
                    typing = false;
                }
            },
            answer = answers.message() => match answer {
                Ok(Some(chunk)) => {
                    if cx.out.json {
                        cx.out.item(json::of(&chunk, "virtax.control.machine.Chunk"), View::Nothing);
                    } else {
                        output.write(&chunk.bytes);
                    }
                }
                Ok(None) => {
                    drop(output);
                    drop(raw);
                    if terminal {
                        let mut stderr = std::io::stderr();
                        let _ = stderr.write_all(b"\r\n");
                    }
                    cx.out.status(Status::Done, &format!("The machine {} stopped, or its serial port closed", id.machine));
                    return Ok(0);
                }
                Err(status) => {
                    drop(raw);
                    return Err(status.into());
                }
            },
            _ = interrupt.recv() => {
                drop(raw);
                return Ok(INTERRUPTED);
            }
        }
        // Ctrl-]: what was typed before it has gone, and what the serial port
        // still writes is taken for a moment before vx leaves.
        if leave {
            drop(raw);
            drop(sender);
            let _ = tokio::time::timeout(DELIVERED_WITHIN, async {
                while let Ok(Some(_)) = answers.message().await {}
            })
            .await;
            return Ok(0);
        }
    }
}
