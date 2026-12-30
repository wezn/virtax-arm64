use std::path::PathBuf;

use tokio_stream::{Stream, StreamExt};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{Request, Response, Status, Streaming};
use virtax_program::passed::{FailingCodec, Passed, failing, pass_on};
use virtax_vmm as vmm;

use crate::names::MachineId;
use crate::proto::reach_server::{Reach, ReachServer};
use crate::proto::{
    CallRequest, CallStart, Chunk, ConsoleRequest, ConsoleStart, MoveProgress, NotMoving,
    ProgressRequest, call_request, console_request,
};
use crate::work::Sockets;

pub struct Reached {
    sockets: Sockets,
    landing: crate::work::Landing,
    runs: crate::work::runs::Runs,
}

/// The longest a request for a machine that is landing here waits for it to
/// run here.
const LANDING: std::time::Duration = std::time::Duration::from_secs(10);

pub fn reach(
    sockets: Sockets,
    landing: crate::work::Landing,
    runs: crate::work::runs::Runs,
    check: virtax_cluster::proof::Check,
) -> virtax_program::passed::CutIsFailure<
    tonic::service::interceptor::InterceptedService<
        ReachServer<Reached>,
        virtax_cluster::proof::Check,
    >,
> {
    // A caller's stream it cancelled is not ended (rules/grpc `cut`).
    virtax_program::passed::CutIsFailure(ReachServer::with_interceptor(
        Reached {
            sockets,
            landing,
            runs,
        },
        check,
    ))
}

type Chunks = std::pin::Pin<Box<dyn Stream<Item = Result<Chunk, Status>> + Send>>;

fn not_moving(machine: &str) -> Status {
    virtax_program::failure(
        tonic::Code::FailedPrecondition,
        "the machine is not moving",
        "virtax.worker.NotMoving",
        &NotMoving {
            machine: machine.to_owned(),
        },
    )
}

fn no_such_machine(machine: &str) -> Status {
    virtax_program::failure(
        tonic::Code::NotFound,
        "no such machine",
        "virtax.machine.NoSuchMachine",
        &virtax_machine::proto::NoSuchMachine {
            machine: machine.to_owned(),
        },
    )
}

impl Reached {
    fn socket_now(&self, machine: &MachineId) -> Option<PathBuf> {
        self.sockets
            .read()
            .expect("the sockets are not poisoned")
            .get(machine)
            .cloned()
    }

    fn is_landing(&self, machine: &MachineId) -> bool {
        self.landing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(machine)
    }

    /// The vmm's socket of `machine`; for a machine landing here, once it
    /// runs here, waiting at most [`LANDING`] for it.
    async fn socket(&self, machine: &str) -> Result<PathBuf, Status> {
        let id = MachineId::from(machine);
        let since = std::time::Instant::now();
        loop {
            if let Some(socket) = self.socket_now(&id) {
                return Ok(socket);
            }
            if !self.is_landing(&id) || since.elapsed() >= LANDING {
                return Err(no_such_machine(machine));
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

fn chunks(answer: impl Stream<Item = Result<vmm::Characters, Status>> + Send + 'static) -> Chunks {
    Box::pin(answer.map(|characters| {
        characters.map(|characters| Chunk {
            bytes: characters.bytes,
        })
    }))
}

fn ends(step: &crate::progress::Step) -> bool {
    matches!(
        step,
        crate::progress::Step::Done { .. } | crate::progress::Step::Failed { .. }
    )
}

/// A step of a move as the wire says it.
fn said_of(moving: crate::progress::Moving) -> MoveProgress {
    use crate::progress::Step;
    use crate::proto::move_progress::Step as Said;
    let mut said = MoveProgress {
        machine: moving.machine.0,
        from: moving.from.0,
        to: moving.to.0,
        ..MoveProgress::default()
    };
    match moving.step {
        Step::Preparing => said.set_step(Said::Preparing),
        Step::CopyingMemory { round, remaining } => {
            said.set_step(Said::CopyingMemory);
            said.round = Some(round);
            said.remaining = Some(remaining);
        }
        Step::SwitchingOver => said.set_step(Said::SwitchingOver),
        Step::Done { held_still_ms } => {
            said.set_step(Said::Done);
            said.held_still = Some(held_still_ms);
        }
        Step::Failed { why } => {
            said.set_step(Said::Failed);
            said.why = Some(why);
        }
    }
    said
}

fn started<T>(first: Option<T>) -> Result<T, Status> {
    first.ok_or_else(|| Status::invalid_argument("the first message of a request is its start"))
}

#[tonic::async_trait]
impl Reach for Reached {
    /// Runs once this worker has run the machine's guest since the machine
    /// came here; does not when it has no vmm for it, or holds it only built
    /// ahead or paused and has never let it run, and from then on starts its
    /// guest only while its own view still has it here; says nothing only
    /// when it cannot tell (before it knows the guests it holds after it
    /// started again, a vmm found paused then, or a start under way that does
    /// not end within [`STARTING_WAIT`](crate::work::runs::STARTING_WAIT)).
    async fn runs(
        &self,
        request: Request<crate::proto::RunsRequest>,
    ) -> Result<Response<crate::proto::RunsAnswer>, Status> {
        use crate::work::runs::{Answer, STARTING_WAIT};
        let request = request.into_inner();
        let id = MachineId::from(request.machine.as_str());
        let since = std::time::Instant::now();
        let runs = loop {
            match crate::work::runs::answer(&self.runs, &id, request.at, request.keep) {
                Answer::Runs => break Some(true),
                Answer::DoesNot => break Some(false),
                Answer::CannotTell => break None,
                Answer::Starting if since.elapsed() >= STARTING_WAIT => break None,
                Answer::Starting => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
            }
        };
        Ok(Response::new(crate::proto::RunsAnswer { runs, view: None }))
    }

    async fn progress(
        &self,
        request: Request<ProgressRequest>,
    ) -> Result<
        Response<std::pin::Pin<Box<dyn Stream<Item = Result<MoveProgress, Status>> + Send>>>,
        Status,
    > {
        let machine = request.into_inner().machine;
        let id = MachineId::from(machine.as_str());
        let Some((now, mut later)) = crate::progress::follow(&id) else {
            return Err(if self.socket(&machine).await.is_ok() {
                not_moving(&machine)
            } else {
                no_such_machine(&machine)
            });
        };
        let (sending, said) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut step = now;
            loop {
                let ended = ends(&step.step);
                if sending.send(Ok(said_of(step))).await.is_err() || ended {
                    return;
                }
                step = loop {
                    match later.recv().await {
                        Ok(next) => break next,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    }
                };
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(said),
        )))
    }

    async fn console(
        &self,
        request: Request<Streaming<ConsoleRequest>>,
    ) -> Result<Response<Chunks>, Status> {
        let mut typed = request.into_inner();
        let ConsoleStart { machine } = started(match typed.message().await? {
            Some(ConsoleRequest {
                request: Some(console_request::Request::Start(start)),
            }) => Some(start),
            _ => None,
        })?;
        let mut orders = crate::vmm::orders_grpc(&self.socket(&machine).await?);
        let (send, receive) = tokio::sync::mpsc::channel(16);
        let mut failed = pass_on(
            typed,
            |message: ConsoleRequest| match message.request {
                Some(console_request::Request::Chunk(chunk)) => Some(vmm::ConsoleRequest {
                    typed: Some(vmm::Characters { bytes: chunk.bytes }),
                }),
                Some(console_request::Request::Start(_)) | None => None,
            },
            send,
        );
        let mut out = Request::new(tokio_stream::wrappers::ReceiverStream::new(receive));
        out.extensions_mut()
            .insert(tonic::GrpcMethod::new("virtax.vmm.Vmm", "Console"));
        let consoled = async {
            orders.ready().await.map_err(|error| {
                Status::unavailable(format!("the machine's vmm cannot be reached: {error}"))
            })?;
            orders
                .streaming(
                    out,
                    PathAndQuery::from_static("/virtax.vmm.Vmm/Console"),
                    FailingCodec(tonic_prost::ProstCodec::<
                        vmm::ConsoleRequest,
                        vmm::Characters,
                    >::default()),
                )
                .await
        };
        let answer = match consoled.await {
            Ok(answer) => answer.into_inner(),
            Err(_) if let Some(said) = failed.now() => {
                return Ok(Response::new(Box::pin(tokio_stream::iter([Err(said)]))));
            }
            Err(status) => return Err(status),
        };
        Ok(Response::new(chunks(failing(answer, failed))))
    }

    async fn call(
        &self,
        request: Request<Streaming<CallRequest>>,
    ) -> Result<Response<Chunks>, Status> {
        use tracing::Instrument;
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        use virtax_program::telemetry::grpc::{
            ExtractedContext, GuestCallKind, classify_guest_method, finish_grpc_span,
        };
        use virtax_program::telemetry::propagate::inject_grpc;

        let parent = request
            .extensions()
            .get::<ExtractedContext>()
            .map(|extracted| extracted.0.clone());
        let mut said = request.into_inner();
        let CallStart { machine, method } = started(match said.message().await? {
            Some(CallRequest {
                request: Some(call_request::Request::Start(start)),
            }) => Some(start),
            _ => None,
        })?;
        let traced = classify_guest_method(&method) == GuestCallKind::Traced;
        let span = traced.then(|| {
            let span = tracing::info_span!(
                parent: None,
                "grpc.server",
                otel.name = "virtax.worker.Reach/Call",
                otel.kind = "server",
                rpc.system = "grpc",
                rpc.service = "virtax.worker.Reach",
                rpc.method = "Call",
                "virtax.guest.method" = %method,
                "virtax.machine.id" = %machine,
            );
            if let Some(parent) = parent {
                let _ = span.set_parent(parent);
            }
            span
        });
        let mut orders = match self.socket(&machine).await {
            Ok(socket) => {
                crate::services::library::passed(&socket).await;
                crate::vmm::orders_grpc(&socket)
            }
            Err(status) => {
                if let Some(span) = &span {
                    finish_grpc_span(span, status.code() as i32, Some(status.message()), true);
                }
                return Err(status);
            }
        };
        let (send, receive) = tokio::sync::mpsc::channel(16);
        let opened = vmm::CallRequest { method, said: None };
        if send.send(Passed::Message(opened)).await.is_err() {
            return Err(Status::unavailable("the machine's vmm cannot be reached"));
        }
        // What the caller says goes on until it ends where the caller ended
        // it; a stream that fails fails the call to the vmm, not ends it.
        let mut failed = pass_on(
            said,
            |message: CallRequest| match message.request {
                Some(call_request::Request::Chunk(chunk)) => Some(vmm::CallRequest {
                    method: String::new(),
                    said: Some(vmm::Characters { bytes: chunk.bytes }),
                }),
                Some(call_request::Request::Start(_)) | None => None,
            },
            send,
        );
        let mut out = Request::new(tokio_stream::wrappers::ReceiverStream::new(receive));
        if let Some(span) = &span {
            inject_grpc(&span.context(), out.metadata_mut());
        }
        out.extensions_mut()
            .insert(tonic::GrpcMethod::new("virtax.vmm.Vmm", "Call"));
        let calling = async {
            orders.ready().await.map_err(|error| {
                Status::unavailable(format!("the machine's vmm cannot be reached: {error}"))
            })?;
            orders
                .streaming(
                    out,
                    PathAndQuery::from_static("/virtax.vmm.Vmm/Call"),
                    FailingCodec(
                        tonic_prost::ProstCodec::<vmm::CallRequest, vmm::Characters>::default(),
                    ),
                )
                .await
        };
        let called = match &span {
            Some(span) => calling.instrument(span.clone()).await,
            None => calling.await,
        };
        let answer = match called {
            Ok(response) => response.into_inner(),
            Err(_) if let Some(said) = failed.now() => {
                return Ok(Response::new(Box::pin(tokio_stream::iter([Err(said)]))));
            }
            Err(status) => {
                if let Some(span) = &span {
                    finish_grpc_span(span, status.code() as i32, Some(status.message()), true);
                }
                return Err(status);
            }
        };
        match span {
            Some(span) => Ok(Response::new(chunks(failing(
                virtax_program::telemetry::grpc::TracedStream::new(
                    answer,
                    span,
                    virtax_program::telemetry::grpc::Side::Server,
                ),
                failed,
            )))),
            None => Ok(Response::new(chunks(failing(answer, failed)))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    use crate::progress::{Moving, Step, told};
    use crate::proto::move_progress::Step as Said;

    fn moving(machine: &str, step: Step) -> Moving {
        Moving {
            machine: machine.into(),
            from: "worker-0".into(),
            to: "worker-1".into(),
            step,
        }
    }

    fn reached(here: &[&str]) -> Reached {
        let sockets = Sockets::default();
        for machine in here {
            sockets
                .write()
                .unwrap()
                .insert(MachineId::from(*machine), PathBuf::from("/nowhere"));
        }
        Reached {
            sockets,
            landing: crate::work::Landing::default(),
            runs: crate::work::runs::Runs::default(),
        }
    }

    /// A request for a machine landing here waits until it runs here; one
    /// for a machine neither here nor landing is refused at once, and so is
    /// one whose landing ends without it running here.
    #[tokio::test]
    async fn a_request_for_a_machine_landing_here_waits_for_it_to_run_here() {
        let reached = reached(&[]);
        reached
            .landing
            .lock()
            .unwrap()
            .insert(MachineId::from("landing"));
        let (sockets, landing) = (reached.sockets.clone(), reached.landing.clone());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            sockets
                .write()
                .unwrap()
                .insert(MachineId::from("landing"), PathBuf::from("/landed"));
            landing.lock().unwrap().remove(&MachineId::from("landing"));
        });
        assert_eq!(
            reached
                .socket("landing")
                .await
                .map_err(|status| status.message().to_owned()),
            Ok(PathBuf::from("/landed"))
        );

        let started = std::time::Instant::now();
        let missing = reached.socket("nowhere").await.unwrap_err();
        assert_eq!(missing.message(), "no such machine");
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "refused at once"
        );

        reached
            .landing
            .lock()
            .unwrap()
            .insert(MachineId::from("failed"));
        let landing = reached.landing.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            landing.lock().unwrap().remove(&MachineId::from("failed"));
        });
        let failed = reached.socket("failed").await.unwrap_err();
        assert_eq!(failed.message(), "no such machine");
    }

    async fn followed(
        reached: &Reached,
        machine: &str,
    ) -> Result<std::pin::Pin<Box<dyn Stream<Item = Result<MoveProgress, Status>> + Send>>, Status>
    {
        reached
            .progress(Request::new(ProgressRequest {
                machine: machine.into(),
            }))
            .await
            .map(Response::into_inner)
    }

    async fn all(
        mut said: std::pin::Pin<Box<dyn Stream<Item = Result<MoveProgress, Status>> + Send>>,
    ) -> Vec<MoveProgress> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut all = Vec::new();
            while let Some(one) = said.next().await {
                all.push(one.unwrap());
            }
            all
        })
        .await
        .expect("the stream ends")
    }

    #[tokio::test]
    async fn a_machine_that_is_not_here_is_no_such_machine_and_one_here_that_does_not_move_is_not_moving()
     {
        let reached = reached(&["progress-still"]);
        let missing = followed(&reached, "progress-elsewhere")
            .await
            .err()
            .unwrap();
        assert_eq!(missing.code(), tonic::Code::NotFound);
        assert_eq!(missing.message(), "no such machine");
        let still = followed(&reached, "progress-still").await.err().unwrap();
        assert_eq!(still.code(), tonic::Code::FailedPrecondition);
        assert_eq!(still.message(), "the machine is not moving");
    }

    #[tokio::test]
    async fn a_follower_hears_where_the_move_stands_then_each_step_and_nothing_after_it_is_done() {
        let machine = "progress-done";
        let reached = reached(&[machine]);
        told(moving(machine, Step::Preparing));
        told(moving(
            machine,
            Step::CopyingMemory {
                round: 0,
                remaining: 3 << 30,
            },
        ));
        let said = followed(&reached, machine).await.unwrap();
        told(moving(
            machine,
            Step::CopyingMemory {
                round: 1,
                remaining: 1 << 30,
            },
        ));
        told(moving(machine, Step::SwitchingOver));
        told(moving(machine, Step::Done { held_still_ms: 42 }));
        let said = all(said).await;
        let steps: Vec<_> = said
            .iter()
            .map(|one| (one.step(), one.round, one.remaining, one.held_still))
            .collect();
        assert_eq!(
            steps,
            vec![
                (Said::CopyingMemory, Some(0), Some(3 << 30), None),
                (Said::CopyingMemory, Some(1), Some(1 << 30), None),
                (Said::SwitchingOver, None, None, None),
                (Said::Done, None, None, Some(42)),
            ],
            "where it stood when asked first, then each later step, and nothing after done"
        );
        assert!(said.iter().all(|one| one.machine == machine
            && one.from == "worker-0"
            && one.to == "worker-1"
            && one.why.is_none()));
    }

    #[tokio::test]
    async fn a_move_called_off_ends_with_its_words_also_for_one_who_asks_after() {
        let machine = "progress-failed";
        let reached = reached(&[machine]);
        told(moving(machine, Step::Preparing));
        let early = followed(&reached, machine).await.unwrap();
        let why = "worker-1 did not take the last of the machine within 5 s; it runs on here";
        told(moving(machine, Step::Failed { why: why.into() }));
        let early = all(early).await;
        assert_eq!(
            early.iter().map(MoveProgress::step).collect::<Vec<_>>(),
            vec![Said::Preparing, Said::Failed]
        );
        assert_eq!(early[1].why.as_deref(), Some(why));
        let late = all(followed(&reached, machine).await.unwrap()).await;
        assert_eq!(late.len(), 1, "one who asks once it failed hears only that");
        assert_eq!(
            (late[0].step(), late[0].why.as_deref()),
            (Said::Failed, Some(why))
        );
    }

    #[tokio::test]
    async fn a_follower_that_reads_slowly_still_hears_the_end() {
        let machine = "progress-slow";
        let reached = reached(&[machine]);
        told(moving(machine, Step::Preparing));
        let said = followed(&reached, machine).await.unwrap();
        for round in 0..500 {
            told(moving(
                machine,
                Step::CopyingMemory {
                    round,
                    remaining: 1 << 20,
                },
            ));
        }
        told(moving(machine, Step::Done { held_still_ms: 7 }));
        let said = all(said).await;
        assert_eq!(said.first().map(MoveProgress::step), Some(Said::Preparing));
        assert_eq!(
            said.last().map(|one| (one.step(), one.held_still)),
            Some((Said::Done, Some(7)))
        );
        let rounds: Vec<u32> = said.iter().filter_map(|one| one.round).collect();
        assert!(
            rounds.windows(2).all(|pair| pair[0] < pair[1]),
            "rounds come in order, however many a slow follower misses"
        );
    }

    #[tokio::test]
    #[ignore = "types into the console of a machine a vmm runs already, through reach"]
    async fn types_into_a_running_machine_through_reach() {
        let orders = std::env::var("VIRTAX_TRY_ORDERS").expect("VIRTAX_TRY_ORDERS");
        let machine = std::env::var("VIRTAX_TRY_MACHINE").expect("VIRTAX_TRY_MACHINE");
        let sockets = Sockets::default();
        sockets
            .write()
            .unwrap()
            .insert(MachineId::from(machine.as_str()), orders.into());
        let stop = tokio_util::sync::CancellationToken::new();
        let serving = {
            let stop = stop.clone();
            tokio::spawn(async move {
                virtax_program::serve_tcp(
                    tonic::transport::Server::builder().add_service(reach(
                        sockets,
                        crate::work::Landing::default(),
                        crate::work::runs::Runs::default(),
                        virtax_cluster::proof::NodeProof::default().check(),
                    )),
                    "127.0.0.1:7403".parse().unwrap(),
                    stop,
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let lines = crate::console::typed(
            "127.0.0.1",
            virtax_cluster::proof::NodeProof::default().carry(),
            &machine,
            &std::env::var("VIRTAX_TRY_COMMAND").unwrap_or_else(|_| "cat /proc/uptime".into()),
            Duration::from_secs(20),
        )
        .await
        .unwrap();
        println!("{lines:?}");
        assert!(!lines.is_empty());
        stop.cancel();
        let _ = serving.await;
    }
}
