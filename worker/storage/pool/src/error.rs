use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::path::Access;
use crate::pdu::{Protocol, Status};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Initialize,
    Connect,
    Property,
    Enable,
    Identify,
    SetQueues,
    KeepAlive,
    QueueConnect,
    AnaLog,
}

impl std::fmt::Display for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Initialize => "connection initialization",
            Self::Connect => "controller connect",
            Self::Property => "property access",
            Self::Enable => "controller enable",
            Self::Identify => "identify",
            Self::SetQueues => "setting the number of queues",
            Self::KeepAlive => "keep alive",
            Self::QueueConnect => "I/O queue connect",
            Self::AnaLog => "reading the asymmetric namespace access log",
        })
    }
}

/// Why a connection to the target failed or was given up.
#[derive(Clone, Debug, thiserror::Error)]
pub enum Fault {
    #[error("{0}")]
    Io(Arc<io::Error>),
    #[error("the target closed the connection")]
    Closed,
    #[error("the target ended the connection with fatal status {0:#x}")]
    Terminated(u16),
    #[error("the target broke the protocol: {0}")]
    Protocol(#[from] Protocol),
    #[error("{step} failed: {status}")]
    Refused { step: Step, status: Status },
    #[error("{0} got no answer in time")]
    TimedOut(Step),
    #[error("the controller reported a fatal status while being enabled")]
    ControllerFatal,
    #[error("the target asks for authentication, which this client does not do")]
    Authentication,
    #[error("the subsystem shows no namespace with the volume's NGUID here")]
    NoNamespace,
    #[error("the target gave no I/O queue")]
    NoQueues,
    #[error(
        "this controller shows the namespace as {got_bytes} bytes in blocks of {got_block}, the first as {bytes} in {block}"
    )]
    Mismatch {
        bytes: u64,
        block: u32,
        got_bytes: u64,
        got_block: u32,
    },
    #[error("the connection was stopped because a command on it got no answer in time")]
    Stalled,
    #[error("the volume is closing")]
    Closing,
    #[error("an earlier send on this connection was cut part way: nothing more is sent on it")]
    SendCut,
    #[error("the target does not serve the volume on this path: it is {0}")]
    NotServed(Access),
}

impl From<io::Error> for Fault {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::UnexpectedEof => Self::Closed,
            _ => Self::Io(Arc::new(e)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("the target has no paths")]
    NoPaths,
    #[error("a volume needs at least one connection")]
    NoConnections,
    #[error("a timeout of zero")]
    NoTimeout,
    #[error("an NQN of {0} bytes, longer than the 223 NVMe allows")]
    LongNqn(usize),
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum PoolError {
    #[error("{0}")]
    Config(#[from] ConfigError),
    #[error("{len} bytes at {at} are not whole blocks of {block} bytes")]
    Unaligned { at: u64, len: u64, block: u32 },
    #[error("{len} bytes at {at} reach past the end of the volume at {size}")]
    OutOfRange { at: u64, len: u64, size: u64 },
    #[error("the subsystem has no namespace with NGUID {}", hex(.0))]
    NoNamespace([u8; 16]),
    #[error("no controller could be set up; the last try, at {path}: {fault}")]
    Unreachable { path: SocketAddr, fault: Fault },
    #[error("the target refused the command: {0}")]
    Refused(Status),
    #[error("a command got no answer within {0:?}, on every try")]
    TimedOut(Duration),
    #[error("the connection a command was on was lost, on every try: {0}")]
    Lost(Fault),
    #[error("no connection to the target has been up for {0:?}")]
    Unavailable(Duration),
    #[error(
        "a controller that had taken writes was lost before they were flushed; write them again"
    )]
    Unflushed,
    #[error("the volume is closed")]
    Closed,
}

pub(crate) fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
