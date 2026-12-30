use std::pin::Pin;

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Code, Status};
use virtax_cluster::proof::{Carry, NodeProof};
use virtax_cluster::proto::learner;
use virtax_control_api::inside::Unreachable;
use virtax_machine::proto::{Kind, NoInit, Phase, WrongPhase};
use virtax_program::passed::{FailingCodec, Passed};

use crate::api::Api;
use crate::failure;
use crate::machine::no_such_machine;

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the server half is the fake worker's, in the tests"
    )
)]
#[cfg_attr(test, allow(dead_code))]
pub mod proto {
    tonic::include_proto!("virtax.worker");
}

use proto::reach_client::ReachClient;

/// How long a control node waits for a worker to say whether it runs a
/// machine before it takes the worker as silent. It stays above the longest a
/// worker waits before it answers (the worker's `runs::STARTING_WAIT`, 1 s),
/// so that a worker that answers is never taken as silent.
pub(crate) const RUNS_PATIENCE: std::time::Duration = std::time::Duration::from_secs(5);

/// What the worker a machine moved to said when asked whether it runs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Heard {
    /// It answered: true when it runs the machine, false when it surely does
    /// not (or, asked to keep, promised not to).
    Said(bool),
    /// It answered and could not settle it yet, from a view at `view`.
    Unsettled { view: Option<u64> },
    /// Nothing came: no address, no connection, or no answer in time.
    Silent,
}

/// Asks a worker whether it runs `machine`. Every ask carries `at`, the
/// asker's applied index: a worker promises from a view at or past it, never
/// from its own position alone, which is 0 before its first pass after a
/// restart.
pub(crate) async fn ask_runs<T>(
    reach: &mut ReachClient<T>,
    machine: &str,
    at: u64,
    keep: bool,
) -> Result<tonic::Response<proto::RunsAnswer>, Status>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    reach
        .runs(proto::RunsRequest {
            machine: machine.to_owned(),
            at: Some(at),
            keep,
        })
        .await
}

/// How long a control node waits before it asks a worker again whose
/// request did not reach its handler (the worker's program restarting or
/// stopping, a connection refused or reset).
pub(crate) const RUNS_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_millis(250);

/// What asking Runs came to. A request that did not reach the worker's
/// handler is asked again, each time over a fresh connection, until
/// `patience` is over: only then, with nothing heard, is the worker silent.
/// Anything the worker answered in between is taken as it is.
pub(crate) async fn heard<F, Asked>(mut ask: F, patience: std::time::Duration) -> Heard
where
    F: FnMut() -> Asked,
    Asked: std::future::Future<Output = Result<tonic::Response<proto::RunsAnswer>, Status>>,
{
    let until = tokio::time::Instant::now() + patience;
    loop {
        match tokio::time::timeout_at(until, ask()).await {
            Err(_) => return Heard::Silent,
            Ok(Err(status))
                if matches!(
                    status.code(),
                    Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled
                ) =>
            {
                let again = tokio::time::Instant::now() + RUNS_AGAIN_AFTER;
                if again >= until {
                    tokio::time::sleep_until(until).await;
                    return Heard::Silent;
                }
                tokio::time::sleep_until(again).await;
            }
            Ok(Err(_)) => return Heard::Unsettled { view: None },
            Ok(Ok(answer)) => {
                let answer = answer.into_inner();
                return match answer.runs {
                    Some(runs) => Heard::Said(runs),
                    None => Heard::Unsettled { view: answer.view },
                };
            }
        }
    }
}
use proto::{
    CallRequest, CallStart, Chunk, ConsoleRequest, ConsoleStart, ProgressRequest, call_request,
    console_request,
};
use virtax_control_api::machine::{MoveProgress, move_progress};

pub type Pieces = Pin<Box<dyn Stream<Item = Result<Vec<u8>, Status>> + Send>>;

pub fn unreachable(machine: &str) -> Status {
    failure::failure(
        Code::Unavailable,
        "the machine's worker, or init in the machine, does not answer",
        "virtax.control.inside.Unreachable",
        &Unreachable {
            machine: machine.to_owned(),
        },
    )
}

fn lost(status: &Status) -> bool {
    failure::detail_name(status).is_none()
        && matches!(
            status.code(),
            Code::Unavailable | Code::Unknown | Code::Cancelled
        )
}

pub(crate) fn translated(status: Status, machine: &str) -> Status {
    match failure::detail_name(&status).as_deref() {
        Some("virtax.worker.NotMoving") => failure::renamed(&status, "virtax.machine.NotMoving"),
        Some(name) => match name.strip_prefix("virtax.files.") {
            Some(failure) => failure::renamed(&status, &format!("virtax.control.fs.{failure}")),
            None => status,
        },
        None if matches!(
            status.code(),
            Code::Unavailable | Code::Unknown | Code::Cancelled
        ) =>
        {
            unreachable(machine)
        }
        None => status,
    }
}

pub fn not_moving(machine: &str) -> Status {
    failure::failure(
        Code::FailedPrecondition,
        "the machine is not moving",
        "virtax.machine.NotMoving",
        &virtax_machine::proto::NotMoving {
            machine: machine.to_owned(),
        },
    )
}

pub type Progress = Pin<Box<dyn Stream<Item = Result<MoveProgress, Status>> + Send>>;

/// What the worker says of a move, as the control API says it: until it is
/// done or failed, and as unreachable when the worker stops telling before.
pub fn relayed(
    told: impl Stream<Item = Result<proto::MoveProgress, Status>> + Send + 'static,
    machine: &str,
) -> Progress {
    let machine = machine.to_owned();
    let (send, receive) = mpsc::channel(16);
    tokio::spawn(async move {
        let mut told = Box::pin(told);
        loop {
            let next = match told.next().await {
                Some(Ok(said)) => {
                    let step = match said.step() {
                        proto::move_progress::Step::Preparing => move_progress::Step::Preparing,
                        proto::move_progress::Step::CopyingMemory => {
                            move_progress::Step::CopyingMemory
                        }
                        proto::move_progress::Step::SwitchingOver => {
                            move_progress::Step::SwitchingOver
                        }
                        proto::move_progress::Step::Done => move_progress::Step::Done,
                        proto::move_progress::Step::Failed => move_progress::Step::Failed,
                    };
                    let ended = matches!(
                        step,
                        move_progress::Step::Done | move_progress::Step::Failed
                    );
                    let said = MoveProgress {
                        machine: said.machine,
                        from: said.from,
                        to: said.to,
                        step: step as i32,
                        round: said.round,
                        remaining: said.remaining,
                        held_still: said.held_still,
                        why: said.why,
                    };
                    if send.send(Ok(said)).await.is_err() || ended {
                        return;
                    }
                    continue;
                }
                Some(Err(status)) => translated(status, &machine),
                None => unreachable(&machine),
            };
            let _ = send.send(Err(next)).await;
            return;
        }
    });
    Box::pin(ReceiverStream::new(receive))
}

impl Api {
    /// The worker a machine is on, and a way to reach it there.
    fn worker_of(
        &self,
        machine: &str,
        on: Option<&String>,
    ) -> Result<(ReachClient<InterceptedService<Channel, Carry>>, String), Status> {
        let state = self.state();
        let at = on
            .and_then(|on| worker_address(&state, on))
            .ok_or_else(|| unreachable(machine))?;
        let channel = self
            .workers
            .to(&at, virtax_cluster::ports::WORKERS)
            .map_err(|_| unreachable(machine))?;
        let proof = NodeProof::new(Some(&self.cluster.common().node_key))
            .map_err(|refused| Status::internal(refused.to_string()))?;
        Ok((ReachClient::with_interceptor(channel, proof.carry()), at))
    }

    /// How the move of a machine goes, as the worker it is leaving tells it.
    pub async fn progress(&self, machine: &str) -> Result<Progress, Status> {
        let state = self.state();
        let placed = state
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .ok_or_else(|| no_such_machine(machine))?;
        if placed.moving.is_none() {
            return Err(not_moving(machine));
        }
        let (mut reach, at) = self.worker_of(machine, placed.on.as_ref())?;
        let told = reach
            .progress(ProgressRequest {
                machine: machine.to_owned(),
            })
            .await
            .map_err(|status| {
                if lost(&status) {
                    self.workers.forget(&at);
                }
                translated(status, machine)
            })?
            .into_inner();
        Ok(relayed(told, machine))
    }

    /// What `worker` says when asked whether it runs `machine`, from a view at
    /// or past `at`; with `keep`, a worker that cannot tell promises not to run
    /// it and says false.
    pub(crate) async fn runs_on(&self, worker: &str, machine: &str, at: u64, keep: bool) -> Heard {
        let state = self.state();
        let address = worker_address(&state, worker);
        let Some(address) = address else {
            return Heard::Silent;
        };
        let key = self.cluster.common().node_key.clone();
        let ask = || {
            let address = address.clone();
            let key = key.clone();
            async move {
                let channel = virtax_program::tcp_channel(&address, virtax_cluster::ports::WORKERS)
                    .map_err(|error| Status::unavailable(format!("{error:#}")))?;
                let proof = NodeProof::new(Some(&key))
                    .map_err(|refused| Status::internal(refused.to_string()))?;
                let mut reach = ReachClient::with_interceptor(channel, proof.carry());
                ask_runs(&mut reach, machine, at, keep).await
            }
        };
        heard(ask, RUNS_PATIENCE).await
    }

    fn reach(
        &self,
        machine: &str,
        init: bool,
    ) -> Result<
        (
            tonic::client::Grpc<InterceptedService<Channel, Carry>>,
            String,
        ),
        Status,
    > {
        let state = self.state();
        let placed = state
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .ok_or_else(|| no_such_machine(machine))?;
        let kind = placed
            .shape
            .as_ref()
            .map_or(Kind::Oci, |shape| shape.kind());
        if init && kind == Kind::Efi {
            return Err(failure::failure(
                Code::FailedPrecondition,
                "nothing of virtax runs inside an efi machine",
                "virtax.machine.NoInit",
                &NoInit {
                    machine: machine.to_owned(),
                },
            ));
        }
        if placed.phase() != Phase::Running {
            return Err(failure::failure(
                Code::FailedPrecondition,
                "the machine cannot do this in the phase it is in",
                "virtax.machine.WrongPhase",
                &WrongPhase {
                    phase: placed.phase,
                    toward: None,
                },
            ));
        }
        let at = placed
            .on
            .as_ref()
            .and_then(|on| worker_address(&state, on))
            .ok_or_else(|| unreachable(machine))?;
        let channel = self
            .workers
            .to(&at, virtax_cluster::ports::WORKERS)
            .map_err(|_| unreachable(machine))?;
        let proof = NodeProof::new(Some(&self.cluster.common().node_key))
            .map_err(|refused| Status::internal(refused.to_string()))?;
        Ok((
            tonic::client::Grpc::new(InterceptedService::new(channel, proof.carry())),
            at,
        ))
    }

    pub async fn call(&self, machine: &str, method: &str, said: Pieces) -> Result<Pieces, Status> {
        let (mut reach, at) = self.reach(machine, true)?;
        let start = CallRequest {
            request: Some(call_request::Request::Start(CallStart {
                machine: machine.to_owned(),
                method: method.to_owned(),
            })),
        };
        let (send, receive) = mpsc::channel(16);
        if send.send(Passed::Message(start)).await.is_err() {
            return Err(unreachable(machine));
        }
        use tracing::Instrument;
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        use virtax_program::telemetry::grpc::{
            GuestCallKind, Side, TracedStream, classify_guest_method, finish_grpc_span,
        };
        let mut req = tonic::Request::new(ReceiverStream::new(receive));
        // What the caller says goes on until it ends where the caller ended
        // it; a stream that fails (a message too large, a caller gone)
        // cancels the call to the worker, and the caller is answered with
        // what it failed with.
        let mut failed = virtax_program::passed::pass_on(
            said,
            |piece| {
                Some(CallRequest {
                    request: Some(call_request::Request::Chunk(Chunk { bytes: piece })),
                })
            },
            send,
        );
        let span = (classify_guest_method(method) == GuestCallKind::Traced).then(|| {
            tracing::info_span!(
                "grpc.client",
                otel.name = "virtax.worker.Reach/Call",
                otel.kind = "client",
                rpc.system = "grpc",
                rpc.service = "virtax.worker.Reach",
                rpc.method = "Call",
                "virtax.guest.method" = %method,
                "virtax.machine.id" = %machine,
            )
        });
        if let Some(span) = &span {
            virtax_program::telemetry::propagate::inject_grpc(&span.context(), req.metadata_mut());
        }
        req.extensions_mut()
            .insert(tonic::GrpcMethod::new("virtax.worker.Reach", "Call"));
        let calling = async {
            reach.ready().await.map_err(|_| unreachable(machine))?;
            reach
                .streaming(
                    req,
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/virtax.worker.Reach/Call",
                    ),
                    FailingCodec(tonic_prost::ProstCodec::<CallRequest, Chunk>::default()),
                )
                .await
        };
        let called = match &span {
            Some(span) => calling.instrument(span.clone()).await,
            None => calling.await,
        };
        let answered = match called {
            Ok(answered) => answered.into_inner(),
            Err(status) => {
                // The caller's stream failed and the call was cancelled for
                // it: the caller hears what it failed with, in the answers
                // as a refusal comes.
                if let Some(said) = failed.now() {
                    return Ok(Box::pin(tokio_stream::iter([Err(said)])));
                }
                if let Some(span) = &span {
                    finish_grpc_span(span, status.code() as i32, Some(status.message()), false);
                }
                if lost(&status) {
                    self.workers.forget(&at);
                }
                return Err(translated(status, machine));
            }
        };
        let machine = machine.to_owned();
        let translate = move |piece: Result<Chunk, Status>| {
            piece
                .map(|chunk| chunk.bytes)
                .map_err(|status| translated(status, &machine))
        };
        Ok(match span {
            Some(span) => Box::pin(virtax_program::passed::failing(
                TracedStream::new(answered, span, Side::Client).map(translate),
                failed,
            )),
            None => Box::pin(virtax_program::passed::failing(
                answered.map(translate),
                failed,
            )),
        })
    }

    pub async fn unary<A: Message + Default>(
        &self,
        machine: &str,
        method: &str,
        asked: &impl Message,
    ) -> Result<A, Status> {
        let said: Pieces = Box::pin(tokio_stream::iter([Ok(asked.encode_to_vec())]));
        let mut answered = self.call(machine, method, said).await?;
        let mut answer = None;
        while let Some(piece) = answered.next().await {
            answer = Some(piece?);
        }
        let answer = answer.ok_or_else(|| unreachable(machine))?;
        A::decode(answer.as_slice()).map_err(|error| Status::internal(error.to_string()))
    }

    pub async fn serial(&self, machine: &str, typed: Pieces) -> Result<Pieces, Status> {
        let (mut reach, at) = self.reach(machine, false)?;
        let (send, receive) = mpsc::channel(16);
        let start = ConsoleRequest {
            request: Some(console_request::Request::Start(ConsoleStart {
                machine: machine.to_owned(),
            })),
        };
        if send.send(Passed::Message(start)).await.is_err() {
            return Err(unreachable(machine));
        }
        let mut req = tonic::Request::new(ReceiverStream::new(receive));
        let mut failed = virtax_program::passed::pass_on(
            typed,
            |piece| {
                Some(ConsoleRequest {
                    request: Some(console_request::Request::Chunk(Chunk { bytes: piece })),
                })
            },
            send,
        );
        req.extensions_mut()
            .insert(tonic::GrpcMethod::new("virtax.worker.Reach", "Console"));
        let consoled = async {
            reach.ready().await.map_err(|_| unreachable(machine))?;
            reach
                .streaming(
                    req,
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/virtax.worker.Reach/Console",
                    ),
                    FailingCodec(tonic_prost::ProstCodec::<ConsoleRequest, Chunk>::default()),
                )
                .await
        };
        let written = match consoled.await {
            Ok(written) => written.into_inner(),
            Err(status) => {
                if let Some(said) = failed.now() {
                    return Ok(Box::pin(tokio_stream::iter([Err(said)])));
                }
                if lost(&status) {
                    self.workers.forget(&at);
                }
                return Err(translated(status, machine));
            }
        };
        let machine = machine.to_owned();
        Ok(Box::pin(virtax_program::passed::failing(
            written.map(move |piece| {
                piece
                    .map(|chunk| chunk.bytes)
                    .map_err(|status| translated(status, &machine))
            }),
            failed,
        )))
    }
}

#[cfg(test)]
mod progress_tests;

/// The address of the worker named `name`: none when no member is a worker
/// of that name.
fn worker_address(state: &virtax_cluster::state::State, name: &str) -> Option<String> {
    let member = state
        .table::<virtax_cluster::state::Members>()
        .get(&name.to_owned())?;
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Worker(worker) => Some(worker.at.clone()),
        learner::Kind::Ingress(_) => None,
    }
}
