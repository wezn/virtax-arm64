use std::pin::Pin;

use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use virtax_cluster::proto::{Placed, SetEnvironment, SetServices, change::Change};
use virtax_control_api::inside::inside_server::Inside as Service;
use virtax_control_api::inside::{
    CallRequest, Chunk, EnvironmentRequest, ExecRequest, JoinRequest, Line, LogsRequest,
    ServicesRequest, TunnelRequest, Written, call_request, exec_request, join_request,
    tunnel_request, tunnel_start, typed,
};
use virtax_init_proto::init;

use crate::api::Api;
use crate::reach::Pieces;

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl Service for Api {
    async fn exec(
        &self,
        request: Request<Streaming<ExecRequest>>,
    ) -> Result<Response<Answers<Written>>, Status> {
        let mut incoming = request.into_inner();
        let start = match incoming.message().await?.and_then(|first| first.request) {
            Some(exec_request::Request::Start(start)) => Some(start),
            Some(exec_request::Request::Typed(_)) | None => None,
        };
        crate::given::exec_start(start.as_ref())?;
        let start = start.unwrap_or_default();
        let exec = start.exec.unwrap_or_default();
        let first = init::ExecRequest {
            command: exec.command,
            cwd: exec.cwd,
            env: exec.env,
            user: exec.user,
            terminal: exec.terminal.map(|terminal| init::Terminal {
                columns: terminal.columns,
                rows: terminal.rows,
            }),
            timeout: exec.timeout.map(|seconds| seconds as f64),
            typed: None,
            keep: exec.keep,
            name: exec.r#as,
        };
        let (rest, refusals) = crate::given::after_opening(incoming, |message: ExecRequest| {
            let typed = match crate::given::more(message.request)? {
                exec_request::Request::Typed(typed) => typed,
                exec_request::Request::Start(_) => return Ok(None),
            };
            let typed = match crate::given::typed(&typed)? {
                typed::Typed::Bytes(bytes) => init::typed::Typed::Chunk(init::Chunk {
                    bytes: bytes.clone(),
                    ended: false,
                    cut: false,
                }),
                typed::Typed::Resize(resize) => init::typed::Typed::Resize(init::Resize {
                    columns: resize.columns,
                    rows: resize.rows,
                }),
                typed::Typed::Signal(signal) => init::typed::Typed::Signal(*signal),
                typed::Typed::End(end) => init::typed::Typed::End(*end),
            };
            Ok(Some(prost::Message::encode_to_vec(&init::ExecRequest {
                typed: Some(init::Typed { typed: Some(typed) }),
                ..Default::default()
            })))
        });
        let said: Pieces =
            Box::pin(tokio_stream::iter([Ok(prost::Message::encode_to_vec(&first))]).chain(rest));
        let answered = self
            .call(&start.machine, "/virtax.init.Init/Exec", said)
            .await?;
        Ok(Response::new(Box::pin(self.ending(
            crate::given::answering(
                answered.map(|piece| {
                    <Written as prost::Message>::decode(piece?.as_slice())
                        .map_err(|error| Status::internal(error.to_string()))
                }),
                refusals,
            ),
        ))))
    }

    async fn join(
        &self,
        request: Request<Streaming<JoinRequest>>,
    ) -> Result<Response<Answers<Written>>, Status> {
        let mut incoming = request.into_inner();
        let start = match incoming.message().await?.and_then(|first| first.request) {
            Some(join_request::Request::Start(start)) => Some(start),
            Some(join_request::Request::Typed(_)) | None => None,
        };
        crate::given::join_start(start.as_ref())?;
        let start = start.unwrap_or_default();
        let first = init::JoinRequest {
            exec: start.exec,
            typed: None,
            had: start.had,
        };
        let (rest, refusals) = crate::given::after_opening(incoming, |message: JoinRequest| {
            let typed = match crate::given::more(message.request)? {
                join_request::Request::Typed(typed) => typed,
                join_request::Request::Start(_) => return Ok(None),
            };
            let typed = match crate::given::typed(&typed)? {
                typed::Typed::Bytes(bytes) => init::typed::Typed::Chunk(init::Chunk {
                    bytes: bytes.clone(),
                    ended: false,
                    cut: false,
                }),
                typed::Typed::Resize(resize) => init::typed::Typed::Resize(init::Resize {
                    columns: resize.columns,
                    rows: resize.rows,
                }),
                typed::Typed::Signal(signal) => init::typed::Typed::Signal(*signal),
                typed::Typed::End(end) => init::typed::Typed::End(*end),
            };
            Ok(Some(prost::Message::encode_to_vec(&init::JoinRequest {
                exec: String::new(),
                typed: Some(init::Typed { typed: Some(typed) }),
                had: None,
            })))
        });
        let said: Pieces =
            Box::pin(tokio_stream::iter([Ok(prost::Message::encode_to_vec(&first))]).chain(rest));
        let answered = self
            .call(&start.machine, "/virtax.init.Init/Join", said)
            .await?;
        Ok(Response::new(Box::pin(self.ending(
            crate::given::answering(
                answered.map(|piece| {
                    <Written as prost::Message>::decode(piece?.as_slice())
                        .map_err(|error| Status::internal(error.to_string()))
                }),
                refusals,
            ),
        ))))
    }

    async fn tunnel(
        &self,
        request: Request<Streaming<TunnelRequest>>,
    ) -> Result<Response<Answers<Chunk>>, Status> {
        let mut incoming = request.into_inner();
        let start = match incoming.message().await?.and_then(|first| first.request) {
            Some(tunnel_request::Request::Start(start)) => Some(start),
            Some(tunnel_request::Request::Chunk(_)) | None => None,
        };
        crate::given::tunnel_start(start.as_ref())?;
        let start = start.unwrap_or_default();
        let at = match start.to {
            Some(tunnel_start::To::Port(port)) => init::place::At::Port(init::Port {
                port: port.port,
                address: port.address,
            }),
            Some(tunnel_start::To::Socket(socket)) => init::place::At::Socket(socket),
            None => init::place::At::Socket(String::new()),
        };
        let first = init::TunnelRequest {
            to: Some(init::Place { at: Some(at) }),
            sent: None,
            r#as: None,
            halves: start.halves,
        };
        let (rest, refusals) = crate::given::after_opening(incoming, |message: TunnelRequest| {
            Ok(match crate::given::more(message.request)? {
                tunnel_request::Request::Chunk(chunk) => {
                    Some(prost::Message::encode_to_vec(&init::TunnelRequest {
                        sent: Some(init::Chunk {
                            bytes: chunk.bytes,
                            ended: chunk.ended,
                            cut: chunk.cut,
                        }),
                        ..Default::default()
                    }))
                }
                tunnel_request::Request::Start(_) => None,
            })
        });
        let said: Pieces =
            Box::pin(tokio_stream::iter([Ok(prost::Message::encode_to_vec(&first))]).chain(rest));
        let answered = self
            .call(&start.machine, "/virtax.init.Init/Tunnel", said)
            .await?;
        Ok(Response::new(Box::pin(self.ending(
            crate::given::answering(
                answered.map(|piece| {
                    <Chunk as prost::Message>::decode(piece?.as_slice())
                        .map_err(|error| Status::internal(error.to_string()))
                }),
                refusals,
            ),
        ))))
    }

    async fn logs(&self, request: Request<LogsRequest>) -> Result<Response<Answers<Line>>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let asked = init::LogsRequest {
            follow: request.follow,
            tail: request.tail.map(u64::from),
        };
        let said: Pieces = Box::pin(tokio_stream::iter([Ok(prost::Message::encode_to_vec(
            &asked,
        ))]));
        let answered = self
            .call(&request.machine, "/virtax.init.Init/Logs", said)
            .await?;
        Ok(Response::new(Box::pin(self.ending(answered.map(
            |piece| {
                <Line as prost::Message>::decode(piece?.as_slice())
                    .map_err(|error| Status::internal(error.to_string()))
            },
        )))))
    }

    async fn call(
        &self,
        request: Request<Streaming<CallRequest>>,
    ) -> Result<Response<Answers<Chunk>>, Status> {
        let mut incoming = request.into_inner();
        let start = match incoming.message().await?.and_then(|first| first.request) {
            Some(call_request::Request::Start(start)) => Some(start),
            Some(call_request::Request::Chunk(_)) | None => None,
        };
        crate::given::call_start(start.as_ref())?;
        let start = start.unwrap_or_default();
        let first = init::CallRequest {
            service: start.service,
            method: start.method,
            said: None,
        };
        let (rest, refusals) = crate::given::after_opening(incoming, |message: CallRequest| {
            Ok(match crate::given::more(message.request)? {
                call_request::Request::Chunk(chunk) => {
                    Some(prost::Message::encode_to_vec(&init::CallRequest {
                        said: Some(init::Chunk {
                            bytes: chunk.bytes,
                            ended: false,
                            cut: false,
                        }),
                        ..Default::default()
                    }))
                }
                call_request::Request::Start(_) => None,
            })
        });
        let said: Pieces =
            Box::pin(tokio_stream::iter([Ok(prost::Message::encode_to_vec(&first))]).chain(rest));
        let answered = Api::call(self, &start.machine, "/virtax.init.Init/Call", said).await?;
        Ok(Response::new(Box::pin(self.ending(
            crate::given::answering(
                answered.map(|piece| {
                    <Chunk as prost::Message>::decode(piece?.as_slice())
                        .map_err(|error| Status::internal(error.to_string()))
                }),
                refusals,
            ),
        ))))
    }

    async fn environment(
        &self,
        request: Request<EnvironmentRequest>,
    ) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::SetEnvironment(SetEnvironment {
            machine: request.machine,
            environment: request.environment,
        }))
        .await
        .map(crate::answered::answer)
    }

    async fn services(
        &self,
        request: Request<ServicesRequest>,
    ) -> Result<Response<Placed>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.known_services(&request.services)?;
        self.propose(Change::SetServices(SetServices {
            machine: request.machine,
            services: request.services,
        }))
        .await
        .map(crate::answered::answer)
    }
}
