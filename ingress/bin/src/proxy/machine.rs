use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, ToSocketAddrs};
use virtax_machine::{MachineId, Phase};

use super::preface::{Ends, proxy_header};
use crate::state::{HostTarget, View};

pub const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum Unreachable {
    #[error("the host points at nothing: its machine was removed")]
    Nothing,
    #[error("machine {0} is not in the state")]
    Unknown(MachineId),
    #[error("machine {machine} is {phase:?}")]
    NotRunning { machine: MachineId, phase: Phase },
    #[error("machine {0} has no address")]
    NoAddress(MachineId),
}

#[derive(Debug, thiserror::Error)]
pub enum Unanswered {
    #[error(transparent)]
    Unreachable(#[from] Unreachable),
    #[error("no answer within {0:?}")]
    TimedOut(Duration),
    #[error("the machine does not answer")]
    Refused(#[source] io::Error),
    #[error("the cluster has no control node")]
    NoControl,
}

/// Connects to `at`, from `from` when given and of the same family, within
/// `patience`. A `from` the host does not have, as a translated address, is
/// said and let go: the connection is made from whatever the host picks.
async fn connect(
    at: impl ToSocketAddrs,
    from: Option<std::net::IpAddr>,
    patience: Duration,
) -> Result<TcpStream, Unanswered> {
    let connected = async {
        let mut last = io::Error::new(io::ErrorKind::NotFound, "the address names nothing");
        for to in tokio::net::lookup_host(at)
            .await
            .map_err(Unanswered::Refused)?
        {
            let socket = match to {
                std::net::SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4(),
                std::net::SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6(),
            }
            .map_err(Unanswered::Refused)?;
            if let Some(from) = from.filter(|from| from.is_ipv4() == to.is_ipv4())
                && let Err(error) = socket.bind(std::net::SocketAddr::new(from, 0))
            {
                super::control::not_from_said(&from.to_string(), &error);
            }
            match socket.connect(to).await {
                Ok(stream) => return Ok(stream),
                Err(error) => last = error,
            }
        }
        Err(Unanswered::Refused(last))
    };
    tokio::time::timeout(patience, connected)
        .await
        .map_err(|_| Unanswered::TimedOut(patience))?
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Preface {
    Nothing,
    Proxy(Ends),
}

impl Preface {
    pub fn of(proxy_protocol: bool, ends: Ends) -> Self {
        if proxy_protocol {
            Self::Proxy(ends)
        } else {
            Self::Nothing
        }
    }
}

pub fn reach(view: &View, to: Option<&HostTarget>) -> Result<SocketAddr, Unreachable> {
    let to = to.ok_or(Unreachable::Nothing)?;
    let machine = view
        .machine(&to.machine)
        .ok_or_else(|| Unreachable::Unknown(to.machine.clone()))?;
    match machine.phase {
        Phase::Running => {}
        phase @ (Phase::Stopped | Phase::Paused | Phase::Hibernated) => {
            return Err(Unreachable::NotRunning {
                machine: to.machine.clone(),
                phase,
            });
        }
    }
    let address = machine
        .address
        .ok_or_else(|| Unreachable::NoAddress(to.machine.clone()))?;
    Ok(SocketAddr::new(address, to.port))
}

pub async fn dial(at: impl ToSocketAddrs, preface: Preface) -> Result<TcpStream, Unanswered> {
    dial_within(at, preface, PATIENCE).await
}

pub async fn dial_within(
    at: impl ToSocketAddrs,
    preface: Preface,
    patience: Duration,
) -> Result<TcpStream, Unanswered> {
    dial_from_within(at, None, preface, patience).await
}

/// As [`dial_within`], from `from`.
pub async fn dial_from_within(
    at: impl ToSocketAddrs,
    from: Option<std::net::IpAddr>,
    preface: Preface,
    patience: Duration,
) -> Result<TcpStream, Unanswered> {
    let mut stream = connect(at, from, patience).await?;
    stream.set_nodelay(true).map_err(Unanswered::Refused)?;
    if let Preface::Proxy(ends) = preface {
        stream
            .write_all(&proxy_header(ends))
            .await
            .map_err(Unanswered::Refused)?;
    }
    Ok(stream)
}

/// Dials `at` for the caller of `ends` as [`dial_within`] does, opening with
/// a header that names the caller with what `vouch` says of it and of this
/// connection's own ends, so that it holds for this connection alone.
pub async fn dial_vouched_within(
    at: impl ToSocketAddrs,
    from: Option<std::net::IpAddr>,
    ends: Ends,
    vouch: &virtax_cluster::proof::Vouch,
    patience: Duration,
) -> Result<TcpStream, Unanswered> {
    let mut stream = connect(at, from, patience).await?;
    stream.set_nodelay(true).map_err(Unanswered::Refused)?;
    let carried = virtax_cluster::proof::Vouched::Carried {
        caller: ends.caller,
        called: ends.local,
        from: stream.local_addr().map_err(Unanswered::Refused)?,
        to: stream.peer_addr().map_err(Unanswered::Refused)?,
    };
    let said = vouch.of(&carried, std::time::SystemTime::now());
    stream
        .write_all(&super::preface::vouched_header(ends, &said))
        .await
        .map_err(Unanswered::Refused)?;
    Ok(stream)
}
