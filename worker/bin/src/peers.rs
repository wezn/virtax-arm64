use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use virtax_vmm::vm::arch::Shown as Processors;

use crate::names::{MachineId, MemoryLayerName, NodeName};
use crate::proto::{self as wire, workers_server::Workers};

pub type Client = wire::workers_client::WorkersClient<
    tonic::service::interceptor::InterceptedService<
        virtax_program::telemetry::grpc::GrpcClientService<tonic::transport::Channel>,
        virtax_cluster::proof::Carry,
    >,
>;

#[derive(Debug)]
pub enum Asked {
    Expect {
        machine: MachineId,
        from: NodeName,
        /// How the machine is built where it runs now, as its vmm there
        /// says: what the vmm kept for it here is built ahead as.
        built: Option<virtax_vmm::AsBuilt>,
        /// Which attempt of the move this is; empty when the other worker
        /// does not say.
        attempt: String,
        /// Whether the other worker answers for the assets its machines see.
        shows: bool,
        /// The agreed position at which the other worker saw the move; 0
        /// when it does not say.
        position: u64,
        /// The machine's regions, with a machine sent again; none otherwise.
        regions: Vec<crate::state::Region>,
    },
    Bring(wire::Coming),
    Forget {
        machine: MachineId,
        from: NodeName,
        /// The attempt called off; none for whatever attempt is expected.
        attempt: Option<String>,
    },
    /// A round's pages from one sender: written by a task of their own, so
    /// that several senders write at once, and answered with what they held.
    Pages(Box<Pages>),
    /// The last of a moving machine, sent while it is held still: its state
    /// and its last pages, answered once it is ready to run here.
    Last(Box<Last>),
    /// The move is agreed: the machine runs here at once; answered once it
    /// does.
    Run {
        machine: MachineId,
        /// The worker it moved from sends it again when told it was lost
        /// here: only then is it told so.
        sends_again: bool,
        ran: oneshot::Sender<Result<Ran, NotRun>>,
    },
    /// How far a disk of a machine moving here is in the pool: answered once
    /// this worker has followed it there.
    /// A moving machine is held still where it runs: its packets come here
    /// from now on. Answered by a task of its own, never behind the machine's
    /// other jobs.
    Redirect {
        request: wire::RedirectRequest,
        redirected: oneshot::Sender<Result<u64, String>>,
    },
    /// The connections of a machine moving here, carried with nothing
    /// pointed. Answered by a task of its own.
    Carry {
        request: wire::CarryRequest,
        carried: oneshot::Sender<Result<u64, String>>,
    },
    Pushed {
        request: wire::PushedRequest,
        followed: oneshot::Sender<Result<wire::PushedAnswer, String>>,
    },
}

#[derive(Debug)]
pub struct Last {
    pub first: wire::LastChunk,
    pub rest: tonic::Streaming<wire::LastChunk>,
    pub ready: oneshot::Sender<Result<u64, String>>,
}

/// Why a machine does not run here as asked: refused for now, or what was
/// sent of it is no longer here, so that the worker it moved from must send
/// it again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotRun {
    Refused(String),
    Lost(String),
    /// This worker cannot run the machine at all: it could not open its disks
    /// and has let go of everything it had of them.
    Cannot(String),
}

/// What one call of a round's pages came to here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    pub bytes: u64,
    /// Whether a vmm is built ahead here for the machine.
    pub prepared: bool,
    /// How long the call waited for chunks, and laid them, in microseconds.
    pub waited_us: u64,
    pub laid_us: u64,
}

#[derive(Debug)]
pub struct Pages {
    pub first: wire::PageChunk,
    pub rest: tonic::Streaming<wire::PageChunk>,
    pub held: oneshot::Sender<Result<Held, NotHeld>>,
}

/// Why a call of a round's pages was not held here: refused, which the
/// worker it comes from takes as it is, or stalled at one of this worker's
/// own bounds, which a fresh connection may cure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotHeld {
    Refused(String),
    Stalled(String),
}

/// A moved machine runs here: microseconds from the call to it running, and
/// how long it had been running when that was answered, when known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ran {
    pub ran_us: u64,
    pub ran_ago_us: Option<u64>,
}

#[derive(Debug)]
pub struct Asking {
    pub asked: Asked,
    pub answer: oneshot::Sender<Result<(), String>>,
    pub since: std::time::Instant,
}

pub struct Peers {
    asking: mpsc::Sender<Asking>,
    showing: Showing,
    /// What this host's processors can show a machine; when it is not known,
    /// a coming machine is taken without asking, and only its restore says
    /// whether it can run here.
    processors: Option<Arc<Processors>>,
    /// The MSRs this host's KVM takes; when they are not known, the MSRs a
    /// coming machine's state carries are not compared, and its restore
    /// decides.
    msrs: Option<Arc<std::collections::BTreeSet<u32>>>,
}

pub fn peers() -> (Peers, mpsc::Receiver<Asking>) {
    let (asking, asked) = mpsc::channel(16);
    (
        Peers {
            asking,
            showing: Showing::default(),
            processors: None,
            msrs: None,
        },
        asked,
    )
}

/// The files of the assets the machines moving from this worker see, by
/// their names, for the workers they move to.
#[derive(Clone, Default)]
pub struct Showing(Arc<Mutex<HashMap<String, Shown>>>);

struct Shown {
    file: PathBuf,
    moves: usize,
}

/// One move's hold on the assets it shows: they are shown for as long as a
/// move of a machine that sees them holds them.
pub struct Shows {
    showing: Showing,
    seen: String,
}

impl Showing {
    fn shown(&self) -> std::sync::MutexGuard<'_, HashMap<String, Shown>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn show(&self, seen: &str, file: PathBuf) -> Shows {
        self.shown()
            .entry(seen.to_owned())
            .and_modify(|shown| shown.moves += 1)
            .or_insert(Shown { file, moves: 1 });
        Shows {
            showing: self.clone(),
            seen: seen.to_owned(),
        }
    }

    fn file(&self, seen: &str) -> Option<PathBuf> {
        self.shown().get(seen).map(|shown| shown.file.clone())
    }
}

impl Drop for Shows {
    fn drop(&mut self) {
        if let Entry::Occupied(mut shown) = self.showing.shown().entry(self.seen.clone()) {
            shown.get_mut().moves -= 1;
            if shown.get().moves == 0 {
                shown.remove();
            }
        }
    }
}

const PAGE: usize = 4096;
const PIECE: usize = 1 << 20;

/// The name under which a refusal from [`Peers::runs_here`] carries its
/// machine and why.
pub const CANNOT_RUN_HERE: &str = "virtax.worker.CannotRunHere";

fn cannot_run_here(machine: &str, why: String) -> Status {
    virtax_program::failure(
        tonic::Code::Unavailable,
        "the machine cannot be run on this worker",
        CANNOT_RUN_HERE,
        &wire::CannotRunHere {
            machine: machine.to_owned(),
            why,
        },
    )
}

#[cfg(test)]
pub(crate) fn cannot_run_here_for_tests(machine: &str, why: String) -> Status {
    cannot_run_here(machine, why)
}

fn no_such_assets(seen: &str) -> Status {
    virtax_program::failure(
        tonic::Code::NotFound,
        format!("this worker has no assets named {seen}"),
        "virtax.worker.NoSuchAssets",
        &wire::NoSuchAssets {
            seen: seen.to_owned(),
        },
    )
}

/// The runs of `piece` that hold anything but zeros, a page at a time.
fn data_runs(piece: &[u8]) -> Vec<std::ops::Range<usize>> {
    let mut runs: Vec<std::ops::Range<usize>> = Vec::new();
    for (index, page) in piece.chunks(PAGE).enumerate() {
        if page.iter().all(|byte| *byte == 0) {
            continue;
        }
        let start = index * PAGE;
        let end = start + page.len();
        match runs.last_mut() {
            Some(run) if run.end == start => run.end = end,
            _ => runs.push(start..end),
        }
    }
    runs
}

fn send_assets(
    file: &std::fs::File,
    size: u64,
    send: &mpsc::Sender<Result<wire::AssetsChunk, Status>>,
) {
    let mut piece = vec![0; PIECE];
    let mut at = 0;
    let mut sent = false;
    while at < size {
        let length = usize::try_from((size - at).min(PIECE as u64)).unwrap_or(PIECE);
        if let Err(error) = file.read_exact_at(&mut piece[..length], at) {
            let _ = send.blocking_send(Err(Status::unavailable(format!(
                "the assets cannot be read: {error}"
            ))));
            return;
        }
        for run in data_runs(&piece[..length]) {
            let chunk = wire::AssetsChunk {
                size,
                at: at + run.start as u64,
                data: bytes::Bytes::copy_from_slice(&piece[run]),
            };
            if send.blocking_send(Ok(chunk)).is_err() {
                return;
            }
            sent = true;
        }
        at += length as u64;
    }
    if !sent {
        let _ = send.blocking_send(Ok(wire::AssetsChunk {
            size,
            at: 0,
            data: bytes::Bytes::new(),
        }));
    }
}

impl Peers {
    pub fn showing(&self) -> Showing {
        self.showing.clone()
    }

    /// These peers, who refuse a coming machine shown more than `here`.
    #[must_use]
    pub fn processors(self, here: Processors) -> Self {
        Self {
            processors: Some(Arc::new(here)),
            ..self
        }
    }

    /// These peers, who refuse a coming machine whose state carries an MSR
    /// this host's KVM does not take, one of `here`.
    #[must_use]
    pub fn msrs(self, here: impl IntoIterator<Item = u32>) -> Self {
        Self {
            msrs: Some(Arc::new(here.into_iter().collect())),
            ..self
        }
    }

    /// Refuses `machine` when this host cannot show it what `built` says it
    /// is shown where it runs: no state of it could ever run here. What it
    /// is shown, when this build cannot read it, is not compared, and its
    /// restore decides.
    fn runs_here(&self, machine: &str, built: Option<&virtax_vmm::AsBuilt>) -> Result<(), Status> {
        let Some(built) = built else {
            return Ok(());
        };
        // What a state carries of MSRs is its host's list, not what the
        // machine was shown: the restore here leaves out one this KVM does
        // not take while it holds its reset value, and refuses one that
        // holds anything else. It decides; this is only said.
        if let Some(lacking) = self.lacks_msrs(built) {
            tracing::info!(%machine, lacking, "a coming machine's state may carry MSRs this host's KVM does not take: its restore here leaves out those at their reset value and refuses any other");
        }
        let Some(here) = &self.processors else {
            return Ok(());
        };
        if built.shown.is_empty() {
            return Ok(());
        }
        let shown = match built.shown.parse::<Processors>() {
            Ok(shown) => shown,
            Err(error) => {
                tracing::warn!(%machine, %error, "what a coming machine is shown is not compared with this worker's processors: its restore decides whether it can run here");
                return Ok(());
            }
        };
        let why = match shown.lacks(here) {
            lacks if lacks.is_empty() => return Ok(()),
            lacks => format!(
                "its processors, as its KVM said when the worker started, cannot show the machine all it is shown where it runs; they lack {}",
                lacks.join(", ")
            ),
        };
        tracing::warn!(%machine, "a coming machine is refused: {why}");
        Err(cannot_run_here(machine, why))
    }

    /// The MSRs a machine built as `built` may carry in its state that this
    /// host's KVM does not take; none when it takes them all, or when either
    /// side does not say.
    fn lacks_msrs(&self, built: &virtax_vmm::AsBuilt) -> Option<String> {
        let here = self.msrs.as_ref()?;
        let lacking: Vec<String> = built
            .msrs
            .iter()
            .filter(|msr| !here.contains(msr))
            .map(|msr| format!("{msr:#x}"))
            .collect();
        (!lacking.is_empty()).then(|| lacking.join(", "))
    }

    async fn ask(&self, asked: Asked) -> Result<(), Status> {
        let (answer, answered) = oneshot::channel();
        self.asking
            .send(Asking {
                asked,
                answer,
                since: std::time::Instant::now(),
            })
            .await
            .map_err(|_| Status::unavailable("this worker does not take machines now"))?;
        answered
            .await
            .map_err(|_| Status::unavailable("this worker stopped before it answered"))?
            .map_err(Status::failed_precondition)
    }
}

#[tonic::async_trait]
impl Workers for Peers {
    async fn assets(
        &self,
        request: Request<wire::AssetsRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<wire::AssetsChunk>>, Status> {
        let seen = request.into_inner().seen;
        let file = self
            .showing
            .file(&seen)
            .ok_or_else(|| no_such_assets(&seen))?;
        let opened = std::fs::File::open(&file).map_err(|_| no_such_assets(&seen))?;
        let size = opened
            .metadata()
            .map_err(|error| Status::unavailable(format!("the assets cannot be read: {error}")))?
            .len();
        let (send, chunks) = mpsc::channel(4);
        tokio::task::spawn_blocking(move || send_assets(&opened, size, &send));
        Ok(Response::new(Box::pin(ReceiverStream::new(chunks))))
    }

    async fn expect(
        &self,
        request: Request<wire::ExpectRequest>,
    ) -> Result<Response<wire::ExpectAnswer>, Status> {
        let wire::ExpectRequest {
            machine,
            from,
            built,
            attempt,
            assets,
            position,
            regions,
        } = request.into_inner();
        self.runs_here(&machine, built.as_ref())?;
        self.ask(Asked::Expect {
            machine: machine.as_str().into(),
            from: from.as_str().into(),
            built,
            attempt,
            shows: assets,
            position,
            regions: regions
                .into_iter()
                .map(|region| crate::state::Region {
                    at: region.at,
                    size: region.size,
                    layers: region
                        .layers
                        .into_iter()
                        .map(MemoryLayerName::from)
                        .collect(),
                })
                .collect(),
        })
        .await?;
        Ok(Response::new(wire::ExpectAnswer {
            expecting: machine,
            runs: true,
            parts: true,
        }))
    }

    async fn bring(
        &self,
        request: Request<wire::Coming>,
    ) -> Result<Response<wire::BringAnswer>, Status> {
        let coming = request.into_inner();
        let machine = coming.machine.clone();
        self.ask(Asked::Bring(coming)).await?;
        Ok(Response::new(wire::BringAnswer { brought: machine }))
    }

    async fn forget(
        &self,
        request: Request<wire::ForgetRequest>,
    ) -> Result<Response<wire::ForgetAnswer>, Status> {
        let wire::ForgetRequest {
            machine,
            from,
            attempt,
        } = request.into_inner();
        self.ask(Asked::Forget {
            machine: machine.as_str().into(),
            from: from.as_str().into(),
            attempt: (!attempt.is_empty()).then_some(attempt),
        })
        .await?;
        Ok(Response::new(wire::ForgetAnswer { forgotten: machine }))
    }

    async fn pages(
        &self,
        request: Request<tonic::Streaming<wire::PageChunk>>,
    ) -> Result<Response<wire::PagesHeld>, Status> {
        let mut rest = request.into_inner();
        let first = rest.message().await?.ok_or_else(|| {
            Status::invalid_argument("a call of pages carries at least one chunk")
        })?;
        let (machine, round) = (first.machine.clone(), first.round);
        let (held, written) = oneshot::channel();
        self.ask(Asked::Pages(Box::new(Pages { first, rest, held })))
            .await?;
        let held = written
            .await
            .map_err(|_| Status::unavailable("this worker stopped before it held the pages"))?
            .map_err(|not| match not {
                NotHeld::Refused(why) => Status::failed_precondition(why),
                NotHeld::Stalled(why) => Status::unavailable(why),
            })?;
        Ok(Response::new(wire::PagesHeld {
            machine,
            round,
            bytes: held.bytes,
            prepared: held.prepared,
            waited_us: held.waited_us,
            laid_us: held.laid_us,
        }))
    }

    async fn last(
        &self,
        request: Request<tonic::Streaming<wire::LastChunk>>,
    ) -> Result<Response<wire::LastReady>, Status> {
        let mut rest = request.into_inner();
        let first = rest
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("a call of last carries at least one chunk"))?;
        let machine = first.machine.clone();
        let (ready, readied) = oneshot::channel();
        self.ask(Asked::Last(Box::new(Last { first, rest, ready })))
            .await?;
        let ready_us = readied
            .await
            .map_err(|_| Status::unavailable("this worker stopped before the machine was ready"))?
            .map_err(Status::failed_precondition)?;
        Ok(Response::new(wire::LastReady { machine, ready_us }))
    }

    async fn run(
        &self,
        request: Request<wire::RunRequest>,
    ) -> Result<Response<wire::RunAnswer>, Status> {
        let wire::RunRequest {
            machine,
            sends_again,
            ..
        } = request.into_inner();
        let (ran, done) = oneshot::channel();
        self.ask(Asked::Run {
            machine: machine.as_str().into(),
            sends_again,
            ran,
        })
        .await?;
        let Ran { ran_us, ran_ago_us } = done
            .await
            .map_err(|_| Status::unavailable("this worker stopped before the machine ran"))?
            .map_err(|not| match not {
                NotRun::Refused(why) => Status::failed_precondition(why),
                NotRun::Lost(why) => Status::not_found(why),
                NotRun::Cannot(why) => cannot_run_here(&machine, why),
            })?;
        Ok(Response::new(wire::RunAnswer {
            machine,
            ran_us,
            ran_ago_us,
        }))
    }

    async fn redirect(
        &self,
        request: Request<wire::RedirectRequest>,
    ) -> Result<Response<wire::RedirectAnswer>, Status> {
        let request = request.into_inner();
        let machine = request.machine.clone();
        let (redirected, answered) = oneshot::channel();
        self.ask(Asked::Redirect {
            request,
            redirected,
        })
        .await?;
        let redirected_us = answered
            .await
            .map_err(|_| {
                Status::unavailable("this worker stopped before it took the machine's packets")
            })?
            .map_err(Status::failed_precondition)?;
        Ok(Response::new(wire::RedirectAnswer {
            machine,
            redirected_us,
        }))
    }

    async fn carry(
        &self,
        request: Request<wire::CarryRequest>,
    ) -> Result<Response<wire::CarryAnswer>, Status> {
        let request = request.into_inner();
        let machine = request.machine.clone();
        let (carried, answered) = oneshot::channel();
        self.ask(Asked::Carry { request, carried }).await?;
        let carried_us = answered
            .await
            .map_err(|_| {
                Status::unavailable("this worker stopped before it carried the connections")
            })?
            .map_err(Status::failed_precondition)?;
        Ok(Response::new(wire::CarryAnswer {
            machine,
            carried_us,
        }))
    }

    async fn pushed(
        &self,
        request: Request<wire::PushedRequest>,
    ) -> Result<Response<wire::PushedAnswer>, Status> {
        let (followed, answered) = oneshot::channel();
        self.ask(Asked::Pushed {
            request: request.into_inner(),
            followed,
        })
        .await?;
        let answer = answered
            .await
            .map_err(|_| Status::unavailable("this worker stopped before it followed the disk"))?
            .map_err(Status::failed_precondition)?;
        Ok(Response::new(answer))
    }
}

fn address(text: &str) -> Option<std::net::Ipv4Addr> {
    text.parse().ok()
}

fn flow_to_wire(flow: &virtax_network::Flow) -> wire::Flow {
    wire::Flow {
        machine: flow.machine.to_string(),
        machine_port: u32::from(flow.machine_port),
        other: flow.other.to_string(),
        other_port: u32::from(flow.other_port),
        transport: match flow.transport {
            virtax_network::Transport::Tcp => wire::Transport::Tcp,
            virtax_network::Transport::Udp => wire::Transport::Udp,
        }
        .into(),
    }
}

fn flow_of(flow: Option<&wire::Flow>) -> Option<virtax_network::Flow> {
    let flow = flow?;
    Some(virtax_network::Flow {
        machine: address(&flow.machine)?,
        machine_port: u16::try_from(flow.machine_port).ok()?,
        other: address(&flow.other)?,
        other_port: u16::try_from(flow.other_port).ok()?,
        transport: match wire::Transport::try_from(flow.transport).ok()? {
            wire::Transport::Tcp => virtax_network::Transport::Tcp,
            wire::Transport::Udp => virtax_network::Transport::Udp,
        },
    })
}

pub fn connections_to_wire(connections: &virtax_network::Connections) -> wire::Connections {
    wire::Connections {
        public: connections
            .public
            .iter()
            .map(|public| wire::PublicFlow {
                flow: Some(flow_to_wire(&public.flow)),
                ingress: public.ingress.to_string(),
                answers: public.answers.map(|under| under.to_string()),
            })
            .collect(),
        outside: connections
            .outside
            .iter()
            .map(|outside| wire::OutsideFlow {
                flow: Some(flow_to_wire(&outside.flow)),
                card_of: outside.card_of.to_string(),
                idle_ms: u64::try_from(outside.idle.as_millis()).unwrap_or(u64::MAX),
                left_ms: outside
                    .left
                    .map(|left| u64::try_from(left.as_millis()).unwrap_or(u64::MAX)),
            })
            .collect(),
    }
}

pub fn connections_of(connections: &wire::Connections) -> virtax_network::Connections {
    virtax_network::Connections {
        public: connections
            .public
            .iter()
            .filter_map(|public| {
                Some(virtax_network::PublicFlow {
                    flow: flow_of(public.flow.as_ref())?,
                    ingress: address(&public.ingress)?,
                    answers: public
                        .answers
                        .as_deref()
                        .and_then(|under| under.parse().ok()),
                })
            })
            .collect(),
        outside: connections
            .outside
            .iter()
            .filter_map(|outside| {
                Some(virtax_network::OutsideFlow {
                    flow: flow_of(outside.flow.as_ref())?,
                    card_of: address(&outside.card_of)?,
                    idle: std::time::Duration::from_millis(outside.idle_ms),
                    left: outside.left_ms.map(std::time::Duration::from_millis),
                })
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn asked_for(peers: &Peers, seen: &str) -> Result<Vec<wire::AssetsChunk>, Status> {
        use tokio_stream::StreamExt;
        let mut chunks = peers
            .assets(Request::new(wire::AssetsRequest {
                seen: seen.to_owned(),
            }))
            .await?
            .into_inner();
        let mut all = Vec::new();
        while let Some(chunk) = chunks.next().await {
            all.push(chunk?);
        }
        Ok(all)
    }

    /// The assets a moving machine sees are sent as the one file they are,
    /// its pages of zeros left out as holes, for as long as a move holds
    /// them; then a worker asking for them is told this worker has none.
    #[tokio::test]
    async fn the_assets_a_move_shows_are_sent_whole_with_their_holes_and_only_while_it_shows_them()
    {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("seen.assets");
        let mut bytes = vec![0u8; 5 * PIECE / 2];
        bytes[..PAGE].fill(1);
        bytes[3 * PAGE..5 * PAGE].fill(2);
        bytes[PIECE + 7] = 3;
        let size = bytes.len() as u64 + 3 * PAGE as u64;
        std::fs::write(&file, &bytes).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_len(size)
            .unwrap();
        let (peers, _asked) = peers();
        let shows = peers.showing().show("named", file);
        let chunks = asked_for(&peers, "named").await.unwrap();
        assert!(chunks.iter().all(|chunk| chunk.size == size));
        let pieces: Vec<(u64, usize)> = chunks
            .iter()
            .map(|chunk| (chunk.at, chunk.data.len()))
            .collect();
        assert_eq!(
            pieces,
            vec![(0, PAGE), (3 * PAGE as u64, 2 * PAGE), (PIECE as u64, PAGE)]
        );
        let mut made = vec![0u8; usize::try_from(size).unwrap()];
        for chunk in &chunks {
            let at = usize::try_from(chunk.at).unwrap();
            made[at..at + chunk.data.len()].copy_from_slice(&chunk.data);
        }
        bytes.resize(made.len(), 0);
        assert_eq!(made, bytes);

        drop(shows);
        let refused = asked_for(&peers, "named").await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::NotFound);
        assert_eq!(
            virtax_program::failure_detail::<wire::NoSuchAssets>(
                &refused,
                "virtax.worker.NoSuchAssets"
            ),
            Some(wire::NoSuchAssets {
                seen: "named".into()
            })
        );
    }

    #[test]
    fn connections_cross_between_workers_unchanged() {
        let flow = virtax_network::Flow {
            machine: "10.64.0.3".parse().unwrap(),
            machine_port: 5432,
            other: "203.0.113.9".parse().unwrap(),
            other_port: 40_000,
            transport: virtax_network::Transport::Tcp,
        };
        let connections = virtax_network::Connections {
            public: vec![
                virtax_network::PublicFlow {
                    flow,
                    ingress: "10.20.63.11".parse().unwrap(),
                    answers: None,
                },
                virtax_network::PublicFlow {
                    flow: virtax_network::Flow {
                        other_port: 40_001,
                        ..flow
                    },
                    ingress: "10.20.63.11".parse().unwrap(),
                    answers: Some("203.0.113.10:443".parse().unwrap()),
                },
            ],
            outside: vec![virtax_network::OutsideFlow {
                flow: virtax_network::Flow {
                    transport: virtax_network::Transport::Udp,
                    ..flow
                },
                card_of: "10.20.63.21".parse().unwrap(),
                idle: std::time::Duration::from_millis(1500),
                left: Some(std::time::Duration::from_secs(60)),
            }],
        };
        assert_eq!(
            connections_of(&connections_to_wire(&connections)),
            connections
        );
    }
}
