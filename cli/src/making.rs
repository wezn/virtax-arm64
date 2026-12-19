use std::collections::BTreeMap;

use clap::{Args, ValueEnum};
use virtax::Bytes;

use crate::completion::{self, Thing};
use crate::failure::Failure;

use crate::words::{
    self, Action, BlockDevice, EgressWord, Inner, NetDevice, Ports, Protocol, Rule, Services,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Kind {
    #[value(help = "run a command from the files of an image with virtax's init")]
    Oci,
    #[value(help = "boot the system on the disk through firmware")]
    Efi,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Architecture {
    #[value(name = "x86-64")]
    X86_64,
    #[value(name = "arm64")]
    Arm64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum InterruptController {
    #[value(name = "gic-v3")]
    GicV3,
    #[value(name = "gic-v2")]
    GicV2,
}

pub fn interrupt_controller(controller: InterruptController) -> virtax::InterruptController {
    match controller {
        InterruptController::GicV3 => virtax::InterruptController::GicV3,
        InterruptController::GicV2 => virtax::InterruptController::GicV2,
    }
}

pub fn architecture(architecture: Architecture) -> virtax::Architecture {
    match architecture {
        Architecture::X86_64 => virtax::Architecture::X86_64,
        Architecture::Arm64 => virtax::Architecture::Arm64,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum WhenItEnds {
    #[value(help = "the machine stops")]
    Stop,
    #[value(help = "init starts the command again in the same machine")]
    Restart,
    #[value(help = "init starts the command again when it failed")]
    RestartOnFailure,
}

#[derive(Args, Clone, Debug, Default)]
pub struct Making {
    #[arg(
        long,
        value_enum,
        help = "oci, to run a command from the files of an image with virtax's init; or efi, to boot the system on the disk through firmware. oci unless given"
    )]
    pub kind: Option<Kind>,
    #[arg(
        long,
        add = completion::thing(Thing::Point),
        help = "carry on from this point, with DISK as the boot disk: a copy of the point's boot disk, or the very disk it was taken of. The machine is then of the point's kind and size, and runs what the point's machine ran"
    )]
    pub point: Option<String>,
    #[arg(long, help = "how many processors it has; 1 unless given")]
    pub cpus: Option<u32>,
    #[arg(
        long,
        value_parser = words::size,
        help = "how much memory it has, such as 2G; 1G unless given"
    )]
    pub memory: Option<u64>,
    #[arg(
        long,
        help = "how many processors it can be grown to while it runs; as many as it starts with, unless given"
    )]
    pub most_cpus: Option<u32>,
    #[arg(
        long,
        value_parser = words::size,
        help = "how much memory it can be grown to while it runs; as much as it starts with, unless given"
    )]
    pub most_memory: Option<u64>,
    #[arg(
        long,
        allow_hyphen_values = true,
        help = "a word of the command to run, in place of what the image says to run first; give it once for each word"
    )]
    pub command: Vec<String>,
    #[arg(
        long,
        help = "the directory the command starts in, in place of the image's"
    )]
    pub workdir: Option<String>,
    #[arg(
        long,
        help = "the user the command runs as, by name or number, in place of the image's; root when neither names one"
    )]
    pub user: Option<String>,
    #[arg(
        long,
        value_enum,
        help = "what happens when the command ends: the machine stops, which is what happens unless said; or init starts the command again in the same machine, always or only when it failed"
    )]
    pub when_it_ends: Option<WhenItEnds>,
    #[arg(
        long,
        value_name = "SIGNAL",
        help = "the signal that asks the command to end when the machine is stopped, by its name, such as TERM or RTMIN+3, in place of the one the image names; TERM when the image names none"
    )]
    pub stop_signal: Option<String>,
    #[arg(
        long,
        add = completion::thing(Thing::GuestService),
        help = "a guest service it has; give it once for each"
    )]
    pub service: Vec<String>,
    #[arg(
        long,
        value_parser = words::block_device,
        add = completion::block_device(),
        help = "one more disk beside the boot disk, NAME=DISK or NAME=DISK:PATH; give it once for each"
    )]
    pub block: Vec<BlockDevice>,
    #[arg(
        long,
        value_parser = words::net_device,
        add = completion::net_device(),
        help = "a net, NAME=NETWORK or NAME=NETWORK:ADDRESS; give it once for each"
    )]
    pub net: Vec<NetDevice>,
    #[arg(
        long = "known-as",
        value_parser = words::pair,
        value_name = "NET=NAME",
        help = "a name other machines on the same network find one of its nets by, NET=NAME, such as eth0=db; give it once for each"
    )]
    pub known_as: Vec<(String, String)>,
    #[arg(
        long,
        value_parser = words::egress_word,
        value_name = "NET=RULE",
        help = "what one of its nets may send out, NET=all, NET=none or NET=RULE; give it once for each rule, in the order they are tried; a net it names nowhere lets everything out"
    )]
    pub egress: Vec<(String, EgressWord)>,
    #[arg(
        long,
        add = completion::thing(Thing::Node),
        help = "the worker it goes on; the one the cluster picks, unless given"
    )]
    pub on: Option<String>,
    #[arg(
        long,
        value_enum,
        help = "for an efi machine, the architecture of the system on its disk: x86-64 or arm64. An oci machine is of its boot disk's architecture, and a machine made from a point of the point's, so neither takes it"
    )]
    pub architecture: Option<Architecture>,
    #[arg(
        long,
        value_enum,
        help = "for an oci machine of arm64, the interrupt controller it has for life: gic-v3, or gic-v2 for a machine of at most 8 processors, which runs only on workers that give one. What the cluster chooses, unless given. A machine made from a point has the point's, so it does not take it"
    )]
    pub interrupt_controller: Option<InterruptController>,
}

pub const ONE_GIB: u64 = 1 << 30;

fn egress_not_of_a_net(net: &str) -> Failure {
    Failure::invalid(
        "--egress names a net the machine is not given, or mixes all or none with rules for one net",
    )
    .detail("net", net)
}

fn not_from_point(flag: String) -> Failure {
    Failure::invalid(
        "a machine made from a point takes its kind, its size and what it runs from the point",
    )
    .detail("flag", flag)
}

fn architecture_of_its_disk() -> Failure {
    Failure::invalid(
        "an oci machine is of its boot disk's architecture: --architecture is for an efi machine",
    )
    .detail("flag", "--architecture")
}

fn interrupt_controller_of_oci() -> Failure {
    Failure::invalid(
        "an efi machine has no interrupt controller to choose: --interrupt-controller is for an oci machine",
    )
    .detail("flag", "--interrupt-controller")
}

fn nothing_inside(flag: String) -> Failure {
    Failure::invalid(
        "an efi machine runs nothing of virtax's, so it takes no command, variables, secrets or guest services",
    )
    .detail("flag", flag)
}

fn first_given<const N: usize>(given: [(&str, bool); N]) -> Option<String> {
    given
        .into_iter()
        .find_map(|(flag, given)| given.then(|| flag.to_owned()))
}

/// Gives an SDK builder the name, labels and tags of `--name`, `--label` and `--tag`.
macro_rules! described {
    ($builder:expr, $flags:expr) => {{
        let flags: &$crate::words::Describe = $flags;
        let mut builder = $builder;
        if let Some(name) = &flags.name {
            builder = builder.name(name.clone());
        }
        for (key, value) in &flags.label {
            builder = builder.label(key.clone(), value.clone());
        }
        for tag in &flags.tag {
            builder = builder.tag(tag.clone());
        }
        builder
    }};
}

/// Gives an SDK builder what `--name`, `--label`, `--tag`, `--no-labels` and `--no-tags` say.
macro_rules! redescribed {
    ($builder:expr, $flags:expr) => {{
        let flags: &$crate::words::Redescribe = $flags;
        let mut builder = $crate::making::described!($builder, &flags.describe);
        if flags.no_labels {
            builder = builder.labels(Vec::<(String, String)>::new());
        }
        if flags.no_tags {
            builder = builder.tags(Vec::<String>::new());
        }
        builder
    }};
}

/// Narrows an SDK list by `--name`, `--label` and `--tag`.
macro_rules! filtered {
    ($builder:expr, $flags:expr) => {{
        let flags: &$crate::words::Filter = $flags;
        let mut builder = $builder;
        if let Some(name) = &flags.name {
            builder = builder.name(name.clone());
        }
        for (key, value) in &flags.label {
            builder = builder.label(key.clone(), value.clone());
        }
        for tag in &flags.tag {
            builder = builder.tag(tag.clone());
        }
        builder
    }};
}

pub(crate) use {described, filtered, redescribed};

pub fn block(device: &BlockDevice) -> virtax::Block {
    let block = virtax::Block::new(device.name.clone(), device.disk.clone());
    match &device.mount_at {
        Some(path) => block.mount_at(path.clone()),
        None => block,
    }
}

pub fn net(device: &NetDevice) -> virtax::Net {
    let net = virtax::Net::new(device.name.clone(), device.network.clone());
    match &device.address {
        Some(address) => net.address(address.clone()),
        None => net,
    }
}

pub fn rule(rule: &Rule) -> virtax::Rule {
    let mut made = match rule.action {
        Action::Allow => virtax::Rule::allow(rule.block.clone()),
        Action::Deny => virtax::Rule::deny(rule.block.clone()),
    };
    if let Some(protocol) = rule.protocol {
        made = made.protocol(match protocol {
            Protocol::Tcp => virtax::Protocol::Tcp,
            Protocol::Udp => virtax::Protocol::Udp,
            Protocol::Icmp => virtax::Protocol::Icmp,
        });
    }
    for ports in &rule.ports {
        made = made.ports(match *ports {
            Ports::One(port) => virtax::Ports::One(port),
            Ports::Span(from, to) => virtax::Ports::Span(from, to),
        });
    }
    made
}

pub fn kind(kind: Kind) -> virtax::Kind {
    match kind {
        Kind::Oci => virtax::Kind::Oci,
        Kind::Efi => virtax::Kind::Efi,
    }
}

fn when_it_ends(when: WhenItEnds) -> virtax::WhenItEnds {
    match when {
        WhenItEnds::Stop => virtax::WhenItEnds::Stop,
        WhenItEnds::Restart => virtax::WhenItEnds::Restart,
        WhenItEnds::RestartOnFailure => virtax::WhenItEnds::RestartOnFailure,
    }
}

/// What a machine starts from, as the flags say it.
pub enum Start {
    Oci {
        disk: String,
        size: virtax::Size,
        inside: Box<virtax::Inside>,
        interrupt_controller: Option<virtax::InterruptController>,
    },
    Efi {
        disk: String,
        size: virtax::Size,
        architecture: Option<virtax::Architecture>,
    },
    Point {
        point: String,
        disk: String,
    },
}

impl Making {
    fn inner(&self, inner: &Inner, services: &Services, args: &[String]) -> Option<String> {
        first_given([
            ("--command", !self.command.is_empty()),
            ("--workdir", self.workdir.is_some()),
            ("--user", self.user.is_some()),
            ("--when-it-ends", self.when_it_ends.is_some()),
            ("--stop-signal", self.stop_signal.is_some()),
            ("--service", !self.service.is_empty()),
            ("--config", !services.config.is_empty()),
            ("--env", !inner.env.is_empty()),
            ("--env-secret", !inner.env_secret.is_empty()),
            ("--env-from", !inner.env_from.is_empty()),
            ("--file", !inner.file.is_empty()),
        ])
        .or_else(|| args.first().cloned())
    }

    fn sized(&self) -> Option<String> {
        first_given([
            ("--kind", self.kind.is_some()),
            ("--architecture", self.architecture.is_some()),
            (
                "--interrupt-controller",
                self.interrupt_controller.is_some(),
            ),
            ("--cpus", self.cpus.is_some()),
            ("--memory", self.memory.is_some()),
            ("--most-cpus", self.most_cpus.is_some()),
            ("--most-memory", self.most_memory.is_some()),
        ])
    }

    fn size(&self) -> virtax::Size {
        let cpus = self.cpus.unwrap_or(1);
        let memory = self.memory.unwrap_or(ONE_GIB);
        let size = virtax::Size::new(cpus, Bytes::new(memory));
        if self.most_cpus.is_none() && self.most_memory.is_none() {
            return size;
        }
        size.most(
            virtax::Most::new()
                .cpus(self.most_cpus.unwrap_or(cpus))
                .memory(Bytes::new(self.most_memory.unwrap_or(memory))),
        )
    }

    fn inside(
        &self,
        args: &[String],
        inner: &Inner,
        services: &Services,
    ) -> Result<virtax::Inside, Failure> {
        let mut inside = virtax::Inside::default();
        inside.run.command.clone_from(&self.command);
        inside.run.args = args.to_vec();
        inside.run.workdir.clone_from(&self.workdir);
        inside.run.user.clone_from(&self.user);
        inside.run.when_it_ends = self.when_it_ends.map(when_it_ends);
        inside.run.stop_signal.clone_from(&self.stop_signal);
        inside.environment = environment(inner)?;
        inside.services = self::services(&self.service, services)?;
        Ok(inside)
    }

    pub fn start(
        &self,
        disk: &str,
        args: &[String],
        inner: &Inner,
        services: &Services,
    ) -> Result<Start, Failure> {
        let inside = self.inner(inner, services, args);
        if let Some(point) = &self.point {
            if let Some(taken) = self.sized().or(inside) {
                return Err(not_from_point(taken));
            }
            return Ok(Start::Point {
                point: point.clone(),
                disk: disk.to_owned(),
            });
        }
        let size = self.size();
        Ok(match self.kind {
            Some(Kind::Efi) => match inside {
                Some(flag) => return Err(nothing_inside(flag)),
                None if self.interrupt_controller.is_some() => {
                    return Err(interrupt_controller_of_oci());
                }
                None => Start::Efi {
                    disk: disk.to_owned(),
                    size,
                    architecture: self.architecture.map(architecture),
                },
            },
            Some(Kind::Oci) | None if self.architecture.is_some() => {
                return Err(architecture_of_its_disk());
            }
            Some(Kind::Oci) | None => Start::Oci {
                disk: disk.to_owned(),
                size,
                inside: Box::new(self.inside(args, inner, services)?),
                interrupt_controller: self.interrupt_controller.map(interrupt_controller),
            },
        })
    }

    pub fn devices(&self) -> Result<Vec<virtax::Device>, Failure> {
        if let Some((unknown, _)) = self
            .known_as
            .iter()
            .find(|(of, _)| !self.net.iter().any(|device| device.name == *of))
        {
            return Err(
                Failure::invalid("--known-as names a net that no --net gives")
                    .detail("net", unknown.as_str()),
            );
        }
        let nets = self
            .net
            .iter()
            .map(|device| {
                let mut made = net(device);
                for (_, name) in self.known_as.iter().filter(|(of, _)| *of == device.name) {
                    made = made.found_as(name.clone());
                }
                if let Some(egress) = self.egress_of(&device.name)? {
                    made = made.egress(egress);
                }
                Ok(virtax::Device::Net(made))
            })
            .collect::<Result<Vec<_>, Failure>>()?;
        if let Some((unknown, _)) = self
            .egress
            .iter()
            .find(|(of, _)| !self.net.iter().any(|device| device.name == *of))
        {
            return Err(egress_not_of_a_net(unknown));
        }
        Ok(self
            .block
            .iter()
            .map(|device| virtax::Device::Block(block(device)))
            .chain(nets)
            .collect())
    }

    fn egress_of(&self, name: &str) -> Result<Option<virtax::Egress>, Failure> {
        let said: Vec<&EgressWord> = self
            .egress
            .iter()
            .filter(|(of, _)| of == name)
            .map(|(_, said)| said)
            .collect();
        Ok(match said.as_slice() {
            [] => None,
            [EgressWord::All] => Some(virtax::Egress::Everything),
            [EgressWord::None] => Some(virtax::Egress::Nothing),
            rules => Some(virtax::Egress::Rules(
                rules
                    .iter()
                    .map(|said| match said {
                        EgressWord::Rule(made) => Ok(rule(made)),
                        EgressWord::All | EgressWord::None => Err(egress_not_of_a_net(name)),
                    })
                    .collect::<Result<_, _>>()?,
            )),
        })
    }
}

fn secret(word: &str) -> Result<virtax::SecretRef, Failure> {
    let secret = words::secret(word).map_err(Failure::invalid)?;
    Ok(virtax::SecretRef::new(secret.store, secret.name))
}

pub fn environment(flags: &Inner) -> Result<virtax::Environment, Failure> {
    let mut environment = virtax::Environment::new();
    let plain = flags
        .env
        .iter()
        .map(|(name, value)| Ok::<_, Failure>((name, virtax::EnvValue::Text(value.clone()))));
    let secrets = flags
        .env_secret
        .iter()
        .map(|(name, word)| Ok((name, virtax::EnvValue::Secret(secret(word)?))));
    for variable in plain.chain(secrets) {
        let (name, value) = variable?;
        if environment.env.insert(name.clone(), value).is_some() {
            return Err(Failure::invalid(format!(
                "the variable '{name}' is given twice"
            )));
        }
    }
    for file in &flags.file {
        let given = virtax::SecretFile::new(
            file.path.clone(),
            virtax::SecretRef::new(file.secret.store.clone(), file.secret.name.clone()),
        );
        environment = environment.file(match file.mode {
            Some(mode) => given.mode(mode),
            None => given,
        });
    }
    for store in &flags.env_from {
        environment = environment.env_from(store.clone());
    }
    Ok(environment)
}

pub fn services(names: &[String], flags: &Services) -> Result<Vec<virtax::UsesService>, Failure> {
    let mut configs = BTreeMap::new();
    for (service, text) in &flags.config {
        if !names.contains(service) {
            return Err(Failure::invalid(format!(
                "'{service}' in --config is not one of the guest services given"
            )));
        }
        if serde_json::from_str::<serde_json::Value>(text).is_err() {
            return Err(Failure::invalid(format!(
                "the config '{text}' of the guest service '{service}' is not JSON"
            )));
        }
        configs.insert(service.clone(), text.clone());
    }
    Ok(names
        .iter()
        .map(|service| {
            let uses = virtax::UsesService::new(service.clone());
            match configs.get(service) {
                Some(config) => uses.config(config.clone()),
                None => uses,
            }
        })
        .collect())
}
