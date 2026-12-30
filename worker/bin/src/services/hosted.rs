use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use virtax_cluster::proto::hosted_server::{Hosted, HostedServer};
use virtax_cluster::proto::{
    HostedCallRequest, HostedCallStart, HostedChunk, NoSuchCaller, Placed, WhoIsRequest,
    hosted_call_request,
};
use virtax_init_proto::init;
use virtax_program::passed::{FailingCodec, Passed, failing, pass_on};
use virtax_vmm as vmm;

use crate::names::MachineId;
use crate::work::Sockets;

const CALL: &str = "/virtax.init.Init/Call";
const NO_SUCH_CALLER: &str = "virtax.cluster.NoSuchCaller";

/// The machine on this worker that has an address, as the cluster has it.
pub type WhoIs = Arc<dyn Fn(&str) -> Option<Placed> + Send + Sync>;

/// What the worker answers a host service on the socket it names with
/// `--worker=`.
#[derive(Clone)]
pub struct Answering {
    pub who: WhoIs,
    pub sockets: Sockets,
}

fn no_such_caller(address: &str) -> Status {
    virtax_program::failure(
        tonic::Code::NotFound,
        "no machine on this worker has this address",
        NO_SUCH_CALLER,
        &NoSuchCaller {
            address: address.to_owned(),
        },
    )
}

type Chunks = std::pin::Pin<Box<dyn Stream<Item = Result<HostedChunk, Status>> + Send>>;

impl Answering {
    fn socket(&self, machine: &str) -> Option<PathBuf> {
        self.sockets
            .read()
            .ok()?
            .get(&MachineId::from(machine))
            .cloned()
    }
}

#[tonic::async_trait]
impl Hosted for Answering {
    async fn who_is(&self, request: Request<WhoIsRequest>) -> Result<Response<Placed>, Status> {
        let address = request.into_inner().address;
        (self.who)(&address)
            .map(Response::new)
            .ok_or_else(|| no_such_caller(&address))
    }

    async fn call(
        &self,
        request: Request<Streaming<HostedCallRequest>>,
    ) -> Result<Response<Chunks>, Status> {
        let mut said = request.into_inner();
        let Some(HostedCallRequest {
            request:
                Some(hosted_call_request::Request::Start(HostedCallStart {
                    machine,
                    service,
                    method,
                })),
        }) = said.message().await?
        else {
            return Err(Status::invalid_argument(
                "a call starts with the machine, the service and the method",
            ));
        };
        let socket = self
            .socket(&machine)
            .ok_or_else(|| no_such_caller(&machine))?;
        crate::services::library::passed(&socket).await;
        let first = vmm::CallRequest {
            method: CALL.to_owned(),
            said: Some(vmm::Characters {
                bytes: init::CallRequest {
                    service,
                    method,
                    said: None,
                }
                .encode_to_vec(),
            }),
        };
        let (send, receive) = tokio::sync::mpsc::channel(16);
        if send.send(Passed::Message(first)).await.is_err() {
            return Err(Status::unavailable("the machine's vmm cannot be reached"));
        }
        // A host service's call goes on until it ends where the service
        // ended it; one that fails fails the call into the machine.
        let mut failed = pass_on(
            said,
            |message: HostedCallRequest| match message.request {
                Some(hosted_call_request::Request::Chunk(chunk)) => Some(vmm::CallRequest {
                    method: String::new(),
                    said: Some(vmm::Characters {
                        bytes: init::CallRequest {
                            said: Some(init::Chunk {
                                bytes: chunk.bytes,
                                ended: false,
                                cut: false,
                            }),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    }),
                }),
                Some(hosted_call_request::Request::Start(_)) | None => None,
            },
            send,
        );
        let mut orders = crate::vmm::orders_grpc(&socket);
        let mut out = Request::new(tokio_stream::wrappers::ReceiverStream::new(receive));
        out.extensions_mut()
            .insert(tonic::GrpcMethod::new("virtax.vmm.Vmm", "Call"));
        let called = async {
            orders.ready().await.map_err(|error| {
                Status::unavailable(format!("the machine's vmm cannot be reached: {error}"))
            })?;
            orders
                .streaming(
                    out,
                    tonic::codegen::http::uri::PathAndQuery::from_static("/virtax.vmm.Vmm/Call"),
                    FailingCodec(
                        tonic_prost::ProstCodec::<vmm::CallRequest, vmm::Characters>::default(),
                    ),
                )
                .await
        };
        let answer = match called.await {
            Ok(answer) => answer.into_inner(),
            Err(_) if let Some(said) = failed.now() => {
                return Ok(Response::new(Box::pin(tokio_stream::iter([Err(said)]))));
            }
            Err(status) => return Err(status),
        };
        let answer = failing(answer, failed);
        Ok(Response::new(Box::pin(answer.map(|piece| {
            let piece = piece?;
            init::Chunk::decode(piece.bytes.as_slice())
                .map(|chunk| HostedChunk { bytes: chunk.bytes })
                .map_err(|error| Status::internal(error.to_string()))
        }))))
    }
}

/// Answers on the socket `at` until `stop`. Only the worker and the service's
/// group reach it: the directory it is in is the worker's own, 0750, of the
/// service's group, and no one else can change a name in it, so the socket is
/// opened to that group by its name there.
pub async fn serve(answering: Answering, at: PathBuf, stop: CancellationToken) {
    let opened = {
        let at = at.clone();
        tokio::spawn(async move { reachable(&at).await })
    };
    use tower::Layer;
    let hosted_layer = virtax_program::telemetry::grpc::GrpcServerLayer::new(
        virtax_program::telemetry::grpc::GrpcTrust::Excluded,
        virtax_cluster::proto::METHODS,
        virtax_program::telemetry::grpc::metrics_only,
    );
    let served = virtax_program::serve_unix(
        tonic::transport::Server::builder().add_service(hosted_layer.layer(
            virtax_program::passed::CutIsFailure(HostedServer::new(answering)),
        )),
        &at,
        stop,
    )
    .await;
    opened.abort();
    if let Err(error) = served {
        tracing::error!(socket = %at.display(), "a host service is not answered: {error:#}");
    }
}

async fn reachable(at: &Path) {
    for _ in 0..500 {
        if at.exists() {
            if let Err(error) = std::fs::set_permissions(at, std::fs::Permissions::from_mode(0o666))
            {
                tracing::warn!(socket = %at.display(), "{error}");
            }
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::RwLock;

    use virtax_cluster::proto::hosted_client::HostedClient;
    use virtax_vmm::vmm_server::{Vmm, VmmServer};

    use super::*;

    #[derive(Clone)]
    struct Init;

    #[tonic::async_trait]
    impl Vmm for Init {
        async fn call(
            &self,
            request: Request<Streaming<vmm::CallRequest>>,
        ) -> Result<Response<tonic::codegen::BoxStream<vmm::Characters>>, Status> {
            let mut said = request.into_inner();
            let first = said.message().await?.unwrap_or_default();
            assert_eq!(first.method, CALL);
            let opened = init::CallRequest::decode(first.said.unwrap_or_default().bytes.as_slice())
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            let mut heard = Vec::new();
            while let Some(more) = said.message().await? {
                let more =
                    init::CallRequest::decode(more.said.unwrap_or_default().bytes.as_slice())
                        .map_err(|error| Status::invalid_argument(error.to_string()))?;
                heard.extend(more.said.unwrap_or_default().bytes);
            }
            let answer = format!(
                "{} {} {}",
                opened.service,
                opened.method,
                String::from_utf8_lossy(&heard)
            );
            Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
                vmm::Characters {
                    bytes: init::Chunk {
                        bytes: answer.into_bytes(),
                        ended: false,
                        cut: false,
                    }
                    .encode_to_vec(),
                },
            )]))))
        }
    }

    #[tokio::test]
    async fn a_host_service_learns_who_calls_it_and_calls_that_machines_guest_service() {
        let place = tempfile::tempdir().unwrap();
        let stop = CancellationToken::new();
        let vmm_at = place.path().join("vmm.sock");
        {
            let (at, stop) = (vmm_at.clone(), stop.clone());
            tokio::spawn(async move {
                virtax_program::serve_unix(
                    tonic::transport::Server::builder().add_service(VmmServer::new(Init)),
                    &at,
                    stop,
                )
                .await
            });
        }
        let sockets: Sockets = Arc::new(RwLock::new(BTreeMap::from([(
            MachineId::from("mch_a"),
            vmm_at,
        )])));
        let answering = Answering {
            who: Arc::new(|address| {
                (address == "10.64.0.2").then(|| Placed {
                    id: "mch_a".to_owned(),
                    name: "services-a".to_owned(),
                    ..Default::default()
                })
            }),
            sockets,
        };
        let at = place.path().join("worker.sock");
        tokio::spawn(serve(answering, at.clone(), stop.clone()));
        let mut worker = HostedClient::new(virtax_program::unix_channel(&at));

        let mut placed = None;
        for _ in 0..200 {
            match worker
                .who_is(WhoIsRequest {
                    address: "10.64.0.2".to_owned(),
                })
                .await
            {
                Ok(found) => {
                    placed = Some(found.into_inner());
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
        assert_eq!(placed.unwrap().name, "services-a");
        let mode = std::fs::metadata(&at).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o666);

        let unknown = worker
            .who_is(WhoIsRequest {
                address: "10.64.0.9".to_owned(),
            })
            .await
            .unwrap_err();
        assert_eq!(unknown.code(), tonic::Code::NotFound);
        assert!(virtax_program::failure_detail::<NoSuchCaller>(&unknown, NO_SUCH_CALLER).is_some());

        let start = HostedCallRequest {
            request: Some(hosted_call_request::Request::Start(HostedCallStart {
                machine: "mch_a".to_owned(),
                service: "try-echo".to_owned(),
                method: "/virtax.echo.Echo/Say".to_owned(),
            })),
        };
        let chunk = HostedCallRequest {
            request: Some(hosted_call_request::Request::Chunk(HostedChunk {
                bytes: b"hello".to_vec(),
            })),
        };
        let mut answer = worker
            .call(tokio_stream::iter([start.clone(), chunk]))
            .await
            .unwrap()
            .into_inner();
        let said = answer.message().await.unwrap().unwrap();
        assert_eq!(said.bytes, b"try-echo /virtax.echo.Echo/Say hello");

        let elsewhere = HostedCallRequest {
            request: Some(hosted_call_request::Request::Start(HostedCallStart {
                machine: "mch_elsewhere".to_owned(),
                ..Default::default()
            })),
        };
        let refused = worker
            .call(tokio_stream::iter([elsewhere]))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::NotFound);
        stop.cancel();
    }
}
