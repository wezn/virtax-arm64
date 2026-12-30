use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use virtax_client::api::proof::Proof;
use virtax_cluster::Configuration;
use virtax_cluster::configuration::TelemetryOnly;
use virtax_console::{Api, Proving, Token};

#[derive(Parser)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
struct Started {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    flags: Flags,
}

#[derive(Subcommand)]
enum Command {
    /// Read the control node's configuration as a start does, kek included, and say "ok" or why it cannot be used, with none of its values
    CheckConfig {
        #[arg(long)]
        config: PathBuf,
    },
}

#[derive(clap::Args)]
struct Flags {
    #[arg(long, default_value = "[::]:7480")]
    listen: SocketAddr,
    #[arg(long, required = true)]
    control: Option<virtax_client::ApiName>,
    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
enum Unusable {
    #[error(transparent)]
    Unreadable(#[from] virtax_cluster::configuration::Unreadable),
    #[error("{} names no kek, which seals what browsers carry", .0.display())]
    NoKek(PathBuf),
}

fn checked(config: &Path) -> Result<(), Unusable> {
    match Configuration::load(config)?.common.kek {
        Some(_) => Ok(()),
        None => Err(Unusable::NoKek(config.to_owned())),
    }
}

enum Read {
    Nothing,
    Tried(TelemetryOnly),
    Full(Box<Configuration>),
}

impl Read {
    fn node(&self) -> Option<&str> {
        match self {
            Self::Nothing => None,
            Self::Tried(only) => Some(only.node.as_str()),
            Self::Full(configuration) => Some(configuration.own.name.as_str()),
        }
    }

    fn telemetry(&self) -> Option<&virtax_program::telemetry::TelemetryConfig> {
        match self {
            Self::Nothing => None,
            Self::Tried(only) => only.telemetry.as_ref(),
            Self::Full(configuration) => configuration.common.telemetry.as_ref(),
        }
    }
}

fn read(config: Option<&Path>, tried: bool) -> anyhow::Result<Read> {
    let Some(path) = config else {
        return Ok(Read::Nothing);
    };
    let read = match tried {
        true => Configuration::telemetry_only(path).map(Read::Tried),
        false => Configuration::load(path).map(|full| Read::Full(Box::new(full))),
    };
    read.map_err(|error| anyhow::anyhow!("{}: {error:#}", path.display()))
}

#[tokio::main]
async fn main() -> ExitCode {
    let Started { command, flags } = Started::parse();
    if let Some(Command::CheckConfig { config }) = command {
        return virtax_program::checked::config_checked(checked(&config));
    }
    let tried = std::env::var_os(TRY_KEY);
    let read = match read(flags.config.as_deref(), tried.is_some()) {
        Ok(read) => read,
        Err(error) => {
            eprintln!("error: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    let telemetry = match virtax_program::telemetry::init(
        virtax_program::telemetry::Service::Console,
        read.node(),
        read.telemetry(),
    ) {
        Ok(telemetry) => telemetry,
        Err(error) => {
            eprintln!("error: {:#}", anyhow::Error::from(error));
            return ExitCode::FAILURE;
        }
    };
    let ran = run(flags, tried, read).await;
    telemetry.ended(ran)
}

const TRY_KEY: &str = "VIRTAX_CONSOLE_TRY_KEY";

fn proving(
    tried: Option<std::ffi::OsString>,
    read: Read,
    config: Option<&Path>,
) -> anyhow::Result<Proving> {
    let Some(key) = tried else {
        let Read::Full(configuration) = read else {
            anyhow::bail!(
                "--config names the control node's configuration, whose kek seals what browsers carry"
            );
        };
        return configuration
            .common
            .kek
            .map(Proving::Sessions)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} names no kek",
                    config.unwrap_or(Path::new("--config")).display()
                )
            });
    };
    let key = key
        .into_string()
        .map_err(|_| anyhow::anyhow!("{TRY_KEY} is not text"))?;
    Proof::new(&key).map_err(|_| anyhow::anyhow!("{TRY_KEY} cannot travel as a proof"))?;
    tracing::warn!(
        variable = TRY_KEY,
        "for trying only: every browser is signed in with the API key in the variable"
    );
    Ok(Proving::Tried(Token::new(key)))
}

async fn run(flags: Flags, tried: Option<std::ffi::OsString>, read: Read) -> anyhow::Result<()> {
    let proving = proving(tried, read, flags.config.as_deref())?;
    let control = flags
        .control
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("--control names the cluster's API"))?;
    let services = virtax_client::reach(control, None).await?;
    let console = virtax_console::console(Api::new(services.route()), proving);
    let stop = virtax_program::stop_on_signals()?;
    let listener = tokio::net::TcpListener::bind(flags.listen).await?;
    tracing::info!(at = %flags.listen, "listening");
    axum::serve(
        listener,
        console.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(stop.cancelled_owned())
    .await?;
    Ok(())
}
