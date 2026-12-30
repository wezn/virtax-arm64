mod about;
mod account;
mod again;
mod api;
mod arrive;
mod certificates;
mod cluster;
mod completion;
mod cx;
mod failure;
mod files;
mod gateways;
mod inert;
mod inside;
mod json;
mod license;
mod machine;
mod making;
mod names;
mod out;
mod ports;
mod registries;
mod secrets;
mod services;
mod shown;
mod storage;
mod system;
mod version;
mod words;

use std::process::ExitCode;

use clap::error::ErrorKind;
use clap::{ArgAction, CommandFactory, Parser, Subcommand};

use crate::cx::Cx;
use crate::failure::{Exit, Failure};
use crate::out::Out;

pub type Ran = Result<u8, Failure>;

#[derive(Parser)]
#[command(
    name = "vx",
    bin_name = "vx",
    about = "Use a virtax cluster's control API",
    disable_help_flag = true,
    disable_help_subcommand = true,
    disable_version_flag = true,
    propagate_version = false,
    subcommand_required = false
)]
pub struct Vx {
    #[arg(
        long,
        global = true,
        help = "print the answer as JSON in place of the view"
    )]
    json: bool,
    #[arg(long, global = true, action = ArgAction::Help, help = "print the usage")]
    help: Option<bool>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
pub enum Command {
    #[command(about = "Sign in to a cluster's API through its console")]
    Login(account::Login),
    #[command(about = "Sign out, ending the session on the cluster and forgetting it here")]
    Logout(account::Logout),
    #[command(about = "Show who is calling the API, and with what")]
    Whoami(account::Whoami),
    #[command(about = "Your API keys", subcommand)]
    Key(account::Key),
    #[command(about = "Show which vx this is")]
    Version(version::Version),
    #[command(about = "Print the script that teaches a shell to complete vx")]
    Completion(completion::Completion),
    #[command(about = "The cluster's nodes", subcommand)]
    Node(cluster::Node),
    #[command(about = "The cluster's leader and what happens in it", subcommand)]
    Cluster(cluster::Cluster),
    #[command(about = "Machines, and what reaches inside them", subcommand)]
    Machine(machine::Machine),
    #[command(about = "Disks", subcommand)]
    Disk(storage::Disk),
    #[command(
        about = "Points: a machine's memory and disks at one instant",
        subcommand
    )]
    Point(storage::Point),
    #[command(about = "Networks", subcommand)]
    Network(storage::Network),
    #[command(about = "Public ports", subcommand)]
    Port(ports::Port),
    #[command(about = "SSH gateways", subcommand)]
    Gateway(gateways::Gateway),
    #[command(
        about = "Hosts: machines reached from the outside by a name in DNS",
        subcommand
    )]
    Host(names::Host),
    #[command(about = "Zones the cluster answers DNS for", subcommand)]
    Zone(names::Zone),
    #[command(about = "Certificates that hosts show", subcommand)]
    Certificate(certificates::Certificate),
    #[command(about = "Issuers of certificates", subcommand)]
    Issuer(certificates::Issuer),
    #[command(about = "Ranges of outside addresses", subcommand)]
    Range(ports::Range),
    #[command(about = "Secrets and the stores that keep them", subcommand)]
    Secret(secrets::Secret),
    #[command(
        about = "Registry credentials: sign-ins for registries of private images",
        subcommand
    )]
    RegistryCredential(registries::RegistryCredentials),
    #[command(about = "The host services every worker runs", subcommand)]
    HostService(services::HostService),
    #[command(about = "The guest services a machine can be given", subcommand)]
    GuestService(services::GuestService),
    #[command(about = "The cluster's license", subcommand)]
    License(license::License),
    #[command(about = "Show the usage report this cluster sends boxd, and whether it is sent")]
    UsageReports(license::UsageReports),
}

impl Command {
    async fn run(self, cx: &mut Cx) -> Ran {
        match self {
            Self::Login(command) => command.run(cx).await,
            Self::Logout(command) => command.run(cx).await,
            Self::Whoami(command) => command.run(cx).await,
            Self::Key(command) => command.run(cx).await,
            Self::Version(command) => command.run(cx).await,
            Self::Completion(command) => command.run(cx).await,
            Self::Node(command) => command.run(cx).await,
            Self::Cluster(command) => command.run(cx).await,
            Self::Machine(command) => command.run(cx).await,
            Self::Disk(command) => command.run(cx).await,
            Self::Point(command) => command.run(cx).await,
            Self::Network(command) => command.run(cx).await,
            Self::Port(command) => command.run(cx).await,
            Self::Gateway(command) => command.run(cx).await,
            Self::Host(command) => command.run(cx).await,
            Self::Zone(command) => command.run(cx).await,
            Self::Certificate(command) => command.run(cx).await,
            Self::Issuer(command) => command.run(cx).await,
            Self::Range(command) => command.run(cx).await,
            Self::Secret(command) => command.run(cx).await,
            Self::RegistryCredential(command) => command.run(cx).await,
            Self::HostService(command) => command.run(cx).await,
            Self::GuestService(command) => command.run(cx).await,
            Self::License(command) => command.run(cx).await,
            Self::UsageReports(command) => command.run(cx).await,
        }
    }
}

enum Read {
    Run(bool, Command),
    Usage(String),
    Unreadable(Failure),
}

fn usage_of(path: &[String]) -> String {
    let asked = path.iter().cloned().chain(["--help".to_owned()]);
    match Vx::try_parse_from(asked) {
        Err(help) if matches!(help.kind(), ErrorKind::DisplayHelp) => help.render().to_string(),
        _ => Vx::command().render_help().to_string(),
    }
}

fn read(words: &[String]) -> Read {
    match Vx::try_parse_from(words) {
        Ok(Vx {
            command: Some(command),
            json,
            ..
        }) => Read::Run(json, command),
        Ok(Vx { command: None, .. }) => Read::Usage(Vx::command().render_help().to_string()),
        Err(error) if matches!(error.kind(), ErrorKind::DisplayHelp) => {
            Read::Usage(error.render().to_string())
        }
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::MissingSubcommand | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            ) && failure::is_group(Vx::command(), words) =>
        {
            Read::Usage(usage_of(&failure::group_path(Vx::command(), words)))
        }
        Err(error) => Read::Unreadable(Failure::unreadable_line(&error, Vx::command(), words)),
    }
}

fn main() -> ExitCode {
    completion::complete();
    virtax_program::logs();
    system::prepare();
    let words: Vec<String> = std::env::args().collect();
    let json = words
        .iter()
        .take_while(|argument| *argument != "--")
        .any(|argument| argument == "--json");
    out::problems_as_json(json);
    let (json, command) = match read(&words) {
        Read::Run(json, command) => (json, command),
        Read::Usage(usage) => {
            out::write_out(usage.as_bytes());
            return ExitCode::SUCCESS;
        }
        Read::Unreadable(failure) => {
            Out::new(json).problem(&failure);
            return ExitCode::from(failure::Class::Invalid.exit());
        }
    };
    let mut cx = Cx::new(Out::new(json));
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            cx.out.problem(&Failure::unavailable("vx cannot start"));
            return ExitCode::from(failure::Class::Unavailable.exit());
        }
    };
    match runtime.block_on(command.run(&mut cx)) {
        Ok(code) => ExitCode::from(code),
        Err(failure) => {
            cx.out.problem(&failure);
            ExitCode::from(failure.class.exit())
        }
    }
}

#[cfg(test)]
mod bare {
    use clap::CommandFactory;

    use super::*;

    fn groups(command: &clap::Command, path: Vec<String>, into: &mut Vec<Vec<String>>) {
        if command.has_subcommands() {
            into.push(path.clone());
        }
        for inner in command
            .get_subcommands()
            .filter(|inner| !inner.is_hide_set())
        {
            let mut deeper = path.clone();
            deeper.push(inner.get_name().to_owned());
            groups(inner, deeper, into);
        }
    }

    #[test]
    fn every_group_given_no_command_prints_its_usage_and_given_another_word_names_the_nearest() {
        let mut all = Vec::new();
        groups(&Vx::command(), vec!["vx".to_owned()], &mut all);
        assert!(all.len() >= 20, "{all:?}");
        assert!(all.contains(&vec![
            "vx".to_owned(),
            "machine".to_owned(),
            "fs".to_owned()
        ]));
        for path in all {
            let said = path.join(" ");
            let Read::Usage(usage) = read(&path) else {
                panic!("{said} given no command prints no usage");
            };
            let mut helped = path.clone();
            helped.push("--help".to_owned());
            let Read::Usage(help) = read(&helped) else {
                panic!("{said} --help prints no usage");
            };
            assert_eq!(usage, help, "{said}");
            assert!(usage.contains(&format!("Usage: {said}")), "{said}: {usage}");

            let mut wrong = path.clone();
            wrong.push("zzqx".to_owned());
            let Read::Unreadable(failure) = read(&wrong) else {
                panic!("{said} zzqx is read");
            };
            assert_eq!(failure.class, failure::Class::Invalid, "{said}");
            assert_eq!(
                failure.reason,
                format!("'zzqx' is not one of the commands of {said}")
            );
            assert!(
                failure.details.iter().any(|(name, _)| name == "nearest"),
                "{said}"
            );
        }
    }
}
