use std::str::FromStr;

use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, MethodDescriptor,
};
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{Request, Status, Streaming};
use virtax_client::shape;

use virtax_client::Route;
use virtax_client::api::proof::Proof;

use crate::failure::{Class, Failure};

const CONTROL_PACKAGE: &str = "virtax.control.";
const INPUT_WAITING: usize = 16;
const START: &str = "start";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Area {
    Cluster,
    Network,
    Disk,
    Machine,
    Point,
    Range,
    Port,
    Host,
    Zone,
    Issuer,
    Certificate,
    Secret,
    Access,
    Inside,
    Fs,
    Gateway,
    HostService,
    GuestService,
    RegistryCredential,
    License,
    UsageReports,
}

impl Area {
    pub fn name(self) -> &'static str {
        match self {
            Self::Cluster => "cluster",
            Self::Network => "network",
            Self::Disk => "disk",
            Self::Machine => "machine",
            Self::Point => "point",
            Self::Range => "range",
            Self::Port => "port",
            Self::Host => "host",
            Self::Zone => "zone",
            Self::Issuer => "issuer",
            Self::Certificate => "certificate",
            Self::Secret => "secret",
            Self::Access => "access",
            Self::Inside => "inside",
            Self::Fs => "fs",
            Self::Gateway => "gateway",
            Self::HostService => "hostService",
            Self::GuestService => "guestService",
            Self::RegistryCredential => "registryCredential",
            Self::License => "license",
            Self::UsageReports => "usageReports",
        }
    }

    fn service(self) -> String {
        pascal(self.name())
    }
}

impl FromStr for Area {
    type Err = Failure;

    fn from_str(name: &str) -> Result<Self, Failure> {
        Ok(match name {
            "cluster" => Self::Cluster,
            "network" => Self::Network,
            "disk" => Self::Disk,
            "machine" => Self::Machine,
            "point" => Self::Point,
            "range" => Self::Range,
            "port" => Self::Port,
            "host" => Self::Host,
            "zone" => Self::Zone,
            "issuer" => Self::Issuer,
            "certificate" => Self::Certificate,
            "secret" => Self::Secret,
            "access" => Self::Access,
            "inside" => Self::Inside,
            "fs" => Self::Fs,
            "gateway" => Self::Gateway,
            "hostService" => Self::HostService,
            "guestService" => Self::GuestService,
            "registryCredential" => Self::RegistryCredential,
            "license" => Self::License,
            "usageReports" => Self::UsageReports,
            _ => {
                return Err(
                    Failure::new(Class::Invalid, "the control API has no such area")
                        .with("area", name),
                );
            }
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Own {
    Begin,
    Finish,
    SignOut,
}

impl Own {
    fn name(self) -> &'static str {
        match self {
            Self::Begin => "begin",
            Self::Finish => "finish",
            Self::SignOut => "signOut",
        }
    }

    fn caller(self) -> Caller {
        match self {
            Self::Begin | Self::Finish => Caller::NotNeeded,
            Self::SignOut => Caller::Needed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caller {
    Needed,
    NotNeeded,
}

#[derive(Deserialize)]
pub struct Call {
    pub area: String,
    pub operation: String,
    #[serde(default = "nothing")]
    pub request: Value,
}

fn nothing() -> Value {
    Value::Object(Map::new())
}

#[derive(Clone, Debug)]
pub struct Asked {
    area: Area,
    operation: String,
    request: Value,
    caller: Caller,
}

/// The access calls the console makes itself, by the names of the calls:
/// the page never asks them, however it spells them.
const KEPT: [&str; 5] = ["Begin", "Finish", "SignOut", "Pair", "Paired"];

impl Asked {
    pub fn parse(call: Call) -> Result<Self, Failure> {
        let area: Area = call.area.parse()?;
        let named = pascal(&call.operation);
        let caller = match area {
            Area::Access if KEPT.iter().any(|kept| kept.eq_ignore_ascii_case(&named)) => {
                return Err(
                    Failure::new(Class::Invalid, "the page cannot ask for this operation")
                        .with("area", area.name())
                        .with("operation", call.operation),
                );
            }
            Area::Access if named == "Provider" => Caller::NotNeeded,
            _ => Caller::Needed,
        };
        Ok(Self {
            area,
            operation: call.operation,
            request: call.request,
            caller,
        })
    }

    pub fn own(operation: Own, request: Value) -> Self {
        Self {
            area: Area::Access,
            operation: operation.name().to_owned(),
            request,
            caller: operation.caller(),
        }
    }

    pub fn caller(&self) -> Caller {
        self.caller
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Token(String);

impl Token {
    pub fn new(token: String) -> Self {
        Self(token)
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token(…)")
    }
}

#[derive(Clone, Copy)]
enum Shape {
    Once,
    Stream,
}

#[derive(Clone)]
pub struct Api {
    pool: DescriptorPool,
    route: Route,
}

/// The header that names the browser a request came from, as the ingress
/// node that carried it says; the console hands it on to control as it came.
pub const BROWSER: &str = "virtax-browser";

/// The header with what that ingress node, a node of the cluster, says of
/// [`BROWSER`], in base64: a control node believes the browser only by it.
pub const BROWSER_VOUCH: &str = "virtax-browser-vouch";

/// The call's header with this console's own peer, the node that carried
/// the browser's request here: control believes the browser only when that
/// is an ingress node, as the console cannot tell.
pub const BROWSER_VIA: &str = "virtax-browser-via";

/// A browser as the ingress node named it: the two headers, as they came,
/// and the console's own peer, which carried them.
pub struct Browser {
    pub named: tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    pub said: tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    pub via: std::net::IpAddr,
}

impl Api {
    pub fn new(route: Route) -> Self {
        Self {
            pool: shape::pool().clone(),
            route,
        }
    }

    /// As [`Api::call`], for the browser an ingress node named, if any.
    pub async fn call_for(
        &self,
        asked: Asked,
        proof: Option<&Token>,
        browser: Option<Browser>,
    ) -> Result<DynamicMessage, Failure> {
        self.called(asked, proof, browser).await
    }

    pub async fn ask(&self, asked: Asked, proof: Option<&Token>) -> Result<Value, Failure> {
        let answer = self.call(asked, proof).await?;
        Ok(shape::answer_to_json(&answer))
    }

    pub async fn call(
        &self,
        asked: Asked,
        proof: Option<&Token>,
    ) -> Result<DynamicMessage, Failure> {
        self.called(asked, proof, None).await
    }

    async fn called(
        &self,
        asked: Asked,
        proof: Option<&Token>,
        browser: Option<Browser>,
    ) -> Result<DynamicMessage, Failure> {
        let method = self.method(&asked)?;
        if let Shape::Stream = shape(&method) {
            return Err(Failure::new(
                Class::Invalid,
                "this operation answers with a stream; follow it",
            )
            .with("area", asked.area.name())
            .with("operation", asked.operation));
        }
        let request = message(method.input(), asked.request)?;
        let mut grpc = self.ready().await?;
        let mut request = Request::new(request);
        prove(&mut request, proof)?;
        if let Some(Browser { named, said, via }) = browser
            && let Ok(via) = via.to_canonical().to_string().parse()
        {
            request.metadata_mut().insert(BROWSER, named);
            request.metadata_mut().insert(BROWSER_VOUCH, said);
            request.metadata_mut().insert(BROWSER_VIA, via);
        }
        {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            let cx = tracing::Span::current().context();
            virtax_program::telemetry::propagate::inject_grpc(&cx, request.metadata_mut());
        }
        let answer = grpc
            .unary(request, path(&method)?, Dynamic(method.output()))
            .await
            .map_err(|status| self.failed(&status))?;
        Ok(answer.into_inner())
    }

    pub fn follow(&self, asked: Asked, proof: Option<&Token>) -> Result<Following, Failure> {
        let method = self.method(&asked)?;
        if let Shape::Once = shape(&method) {
            return Err(
                Failure::new(Class::Invalid, "this operation answers once; ask it")
                    .with("area", asked.area.name())
                    .with("operation", asked.operation),
            );
        }
        let (first, then) = match started(&method.input()) {
            Some((start, then)) => (opening(&method.input(), &start, asked.request)?, then),
            None => (
                message(method.input(), asked.request)?,
                Piece::Whole(method.input()),
            ),
        };
        let (sender, receiver) = mpsc::channel(INPUT_WAITING);
        let input = method
            .is_client_streaming()
            .then_some(Input { to: sender, then });
        let requests = tokio_stream::once(first).chain(ReceiverStream::new(receiver));
        let mut request = Request::new(requests);
        prove(&mut request, proof)?;
        Ok(Following {
            input,
            opening: Opening {
                api: self.clone(),
                path: path(&method)?,
                answer: method.output(),
                request,
            },
        })
    }

    fn method(&self, asked: &Asked) -> Result<MethodDescriptor, Failure> {
        let service_name = asked.area.service();
        let service = self
            .pool
            .services()
            .find(|service| {
                service.name() == service_name
                    && service.package_name().starts_with(CONTROL_PACKAGE)
            })
            .ok_or_else(|| {
                Failure::new(
                    Class::Unavailable,
                    "the control API does not offer this area",
                )
                .with("area", asked.area.name())
            })?;
        let method_name = pascal(&asked.operation);
        service
            .methods()
            .find(|method| method.name() == method_name)
            .ok_or_else(|| {
                Failure::new(
                    Class::Unavailable,
                    "the control API does not offer this operation",
                )
                .with("area", asked.area.name())
                .with("operation", asked.operation.clone())
            })
    }

    async fn ready(&self) -> Result<tonic::client::Grpc<Route>, Failure> {
        let mut grpc = tonic::client::Grpc::new(self.route.clone())
            .max_decoding_message_size(virtax_client::MOST_ANSWER);
        grpc.ready().await.map_err(|error| {
            Failure::new(Class::Unavailable, "the control API cannot be reached")
                .with("error", error.to_string())
        })?;
        Ok(grpc)
    }

    fn failed(&self, status: &Status) -> Failure {
        let failed = shape::failure(status);
        Failure {
            class: failed.class,
            reason: failed.reason,
            details: failed.details,
        }
    }
}

pub struct Following {
    pub input: Option<Input>,
    pub opening: Opening,
}

pub struct Input {
    to: mpsc::Sender<DynamicMessage>,
    then: Piece,
}

enum Piece {
    Whole(MessageDescriptor),
    Case(MessageDescriptor, FieldDescriptor),
}

fn started(input: &MessageDescriptor) -> Option<(FieldDescriptor, Piece)> {
    let oneof = input
        .oneofs()
        .filter(|oneof| !oneof.is_synthetic())
        .find(|oneof| oneof.fields().any(|case| case.name() == START))
        .or_else(|| shape::lone_oneof(input))?;
    let mut cases: Vec<FieldDescriptor> = oneof.fields().collect();
    let first = cases
        .iter()
        .position(|case| case.name() == START)
        .unwrap_or_default();
    let start = cases.remove(first);
    let then = cases.into_iter().next()?;
    Some((start, Piece::Case(input.clone(), then)))
}

fn opening(
    outer: &MessageDescriptor,
    start: &FieldDescriptor,
    request: Value,
) -> Result<DynamicMessage, Failure> {
    match start.kind() {
        Kind::Message(_) => case(outer, start, request),
        _ => {
            let value = request.get(start.json_name()).cloned().unwrap_or_default();
            case(outer, start, value)
        }
    }
}

impl Input {
    pub async fn send(&self, input: Value) -> Result<(), Failure> {
        let input = match &self.then {
            Piece::Whole(whole) => message(whole.clone(), input)?,
            Piece::Case(outer, then) => case(outer, then, input)?,
        };
        if self.to.send(input).await.is_err() {
            tracing::debug!("the operation took no more input");
        }
        Ok(())
    }
}

type Requests = tokio_stream::adapters::Chain<
    tokio_stream::Once<DynamicMessage>,
    ReceiverStream<DynamicMessage>,
>;

pub struct Opening {
    api: Api,
    path: PathAndQuery,
    answer: MessageDescriptor,
    request: Request<Requests>,
}

impl Opening {
    pub async fn open(self) -> Result<Answers, Failure> {
        let mut grpc = self.api.ready().await?;
        let answers = grpc
            .streaming(self.request, self.path, Dynamic(self.answer))
            .await
            .map_err(|status| self.api.failed(&status))?;
        Ok(Answers {
            api: self.api,
            answers: answers.into_inner(),
        })
    }
}

pub struct Answers {
    api: Api,
    answers: Streaming<DynamicMessage>,
}

impl Answers {
    pub async fn next(&mut self) -> Option<Result<Value, Failure>> {
        let next = self.answers.next().await?;
        Some(match next {
            Ok(answer) => Ok(shape::answer_to_json(&answer)),
            Err(status) => Err(self.api.failed(&status)),
        })
    }
}

fn shape(method: &MethodDescriptor) -> Shape {
    if method.is_client_streaming() || method.is_server_streaming() {
        Shape::Stream
    } else {
        Shape::Once
    }
}

fn message(descriptor: MessageDescriptor, request: Value) -> Result<DynamicMessage, Failure> {
    let name = descriptor.name().to_owned();
    shape::from_json(descriptor, request).map_err(|error| {
        Failure::new(
            Class::Invalid,
            "the request is not what the operation takes",
        )
        .with("message", name)
        .with("error", error.to_string())
    })
}

fn case(
    outer: &MessageDescriptor,
    chosen: &FieldDescriptor,
    request: Value,
) -> Result<DynamicMessage, Failure> {
    shape::case_from_json(outer.clone(), chosen, request).map_err(|error| {
        Failure::new(
            Class::Invalid,
            "the request is not what the operation takes",
        )
        .with("message", chosen.name())
        .with("error", error.to_string())
    })
}

fn path(method: &MethodDescriptor) -> Result<PathAndQuery, Failure> {
    format!("/{}/{}", method.parent_service().full_name(), method.name())
        .parse()
        .map_err(|_| {
            Failure::new(Class::Unavailable, "the operation has no address")
                .with("operation", method.full_name())
        })
}

fn prove<T>(request: &mut Request<T>, proof: Option<&Token>) -> Result<(), Failure> {
    if let Some(Token(token)) = proof {
        Proof::new(token)
            .map_err(|_| Failure::unproven())?
            .carry(request.metadata_mut());
    }
    Ok(())
}

fn pascal(name: &str) -> String {
    let mut letters = name.chars();
    letters
        .next()
        .map(|first| first.to_ascii_uppercase().to_string() + letters.as_str())
        .unwrap_or_default()
}

struct Dynamic(MessageDescriptor);

impl Codec for Dynamic {
    type Encode = DynamicMessage;
    type Decode = DynamicMessage;
    type Encoder = Encoding;
    type Decoder = Decoding;

    fn encoder(&mut self) -> Encoding {
        Encoding
    }

    fn decoder(&mut self) -> Decoding {
        Decoding(self.0.clone())
    }
}

struct Encoding;

impl Encoder for Encoding {
    type Item = DynamicMessage;
    type Error = Status;

    fn encode(&mut self, item: DynamicMessage, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        prost::Message::encode(&item, dst).map_err(|error| Status::internal(error.to_string()))
    }
}

struct Decoding(MessageDescriptor);

impl Decoder for Decoding {
    type Item = DynamicMessage;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<DynamicMessage>, Status> {
        DynamicMessage::decode(self.0.clone(), src)
            .map(Some)
            .map_err(|error| Status::internal(error.to_string()))
    }
}
