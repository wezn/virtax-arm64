//! What every operation of the API needs given: each request is refused as
//! not given for the first field, in field order, that it leaves out, or
//! that holds a default its type does not allow (an empty id or name, a port
//! or a size of 0), before anything else is looked at.

use tonic::Status;
use virtax_cluster::proto::{HostTarget, Learner, Target, learner};
use virtax_control_api::{
    access, certificate, cluster, disk, fs, gateway, guest_service, host, host_service, inside,
    issuer, license, machine, network, point, port, range, registry, secret, zone,
};
use virtax_machine::proto::{
    Device, Egress, Environment, PortOrRange, SecretRef, Size, Start, UsesService, device,
    env_value, port_or_range, start,
};

use crate::failure::{Field, given, not_given};

/// A request whose fields can be checked as given.
pub trait Given {
    fn given(&self) -> Result<(), Status>;
}

fn of(name: &str) -> Field {
    Field::of(name)
}

fn filled(value: &str, field: &Field) -> Result<(), Status> {
    match value.is_empty() {
        true => Err(not_given(field)),
        false => Ok(()),
    }
}

fn bytes_filled(value: &[u8], field: &Field) -> Result<(), Status> {
    match value.is_empty() {
        true => Err(not_given(field)),
        false => Ok(()),
    }
}

/// An optional id, name or address: "" is never taken as not given.
fn some_filled(value: Option<&String>, field: &Field) -> Result<(), Status> {
    value.map_or(Ok(()), |value| filled(value, field))
}

fn more_than_nothing(value: u64, field: &Field) -> Result<(), Status> {
    match value {
        0 => Err(not_given(field)),
        _ => Ok(()),
    }
}

fn each_filled(values: &[String], field: &Field) -> Result<(), Status> {
    values
        .iter()
        .enumerate()
        .try_for_each(|(at, value)| filled(value, &field.at(at)))
}

fn secret_ref(secret: &SecretRef, field: &Field) -> Result<(), Status> {
    filled(&secret.store, &field.then("store"))?;
    filled(&secret.name, &field.then("name"))
}

fn secret_given(secret: Option<&SecretRef>, field: &Field) -> Result<(), Status> {
    secret_ref(given(secret, field)?, field)
}

fn port_or_range(ports: &PortOrRange, field: &Field) -> Result<(), Status> {
    match given(ports.port_or_range.as_ref(), &field.then("port_or_range"))? {
        port_or_range::PortOrRange::Port(port) => {
            more_than_nothing((*port).into(), &field.then("port"))
        }
        port_or_range::PortOrRange::Ports(span) => {
            more_than_nothing(span.from.into(), &field.then("ports").then("from"))?;
            more_than_nothing(span.to.into(), &field.then("ports").then("to"))
        }
    }
}

fn target(to: &Target, field: &Field) -> Result<(), Status> {
    filled(&to.machine, &field.then("machine"))?;
    filled(&to.net, &field.then("net"))?;
    more_than_nothing(to.port.into(), &field.then("port"))
}

fn host_target(to: &HostTarget, field: &Field) -> Result<(), Status> {
    filled(&to.machine, &field.then("machine"))?;
    more_than_nothing(to.port.into(), &field.then("port"))
}

fn size(size: Option<&Size>, field: &Field) -> Result<(), Status> {
    let size = given(size, field)?;
    more_than_nothing(size.cpus.into(), &field.then("cpus"))?;
    more_than_nothing(size.memory, &field.then("memory"))?;
    if let Some(most) = &size.most {
        let at = field.then("most");
        most.cpus.map_or(Ok(()), |cpus| {
            more_than_nothing(cpus.into(), &at.then("cpus"))
        })?;
        most.memory.map_or(Ok(()), |memory| {
            more_than_nothing(memory, &at.then("memory"))
        })?;
    }
    Ok(())
}

fn environment(environment: &Environment, field: &Field) -> Result<(), Status> {
    let mut keys: Vec<&String> = environment.env.keys().collect();
    keys.sort();
    for key in keys {
        let at = field.then("env").key(key);
        if key.is_empty() {
            return Err(not_given(&at));
        }
        match given(
            environment.env[key].env_value.as_ref(),
            &at.then("env_value"),
        )? {
            env_value::EnvValue::Value(_) => {}
            env_value::EnvValue::Secret(secret) => secret_ref(secret, &at.then("secret"))?,
        }
    }
    each_filled(&environment.env_from, &field.then("env_from"))?;
    for (index, file) in environment.files.iter().enumerate() {
        let at = field.then("files").at(index);
        filled(&file.path, &at.then("path"))?;
        secret_given(file.secret.as_ref(), &at.then("secret"))?;
        some_filled(file.user.as_ref(), &at.then("user"))?;
    }
    Ok(())
}

fn services(services: &[UsesService], field: &Field) -> Result<(), Status> {
    services
        .iter()
        .enumerate()
        .try_for_each(|(at, uses)| filled(&uses.service, &field.at(at).then("service")))
}

fn start(start: Option<&Start>, field: &Field) -> Result<(), Status> {
    let start = given(start, field)?;
    match given(start.from.as_ref(), &field.then("from"))? {
        start::From::Oci(oci) => {
            let at = field.then("oci");
            filled(&oci.disk, &at.then("disk"))?;
            size(oci.size.as_ref(), &at.then("size"))?;
            if let Some(inside) = &oci.inside {
                let at = at.then("inside");
                if let Some(run) = &inside.run {
                    some_filled(run.user.as_ref(), &at.then("run").then("user"))?;
                }
                if let Some(given) = &inside.environment {
                    environment(given, &at.then("environment"))?;
                }
                services(&inside.services, &at.then("services"))?;
            }
            Ok(())
        }
        start::From::Efi(efi) => {
            let at = field.then("efi");
            filled(&efi.disk, &at.then("disk"))?;
            size(efi.size.as_ref(), &at.then("size"))
        }
        start::From::Point(point) => {
            let at = field.then("point");
            filled(&point.point, &at.then("point"))?;
            filled(&point.disk, &at.then("disk"))
        }
    }
}

/// An egress that is there and says nothing is named by its oneof.
fn egress(egress: &Egress, field: &Field) -> Result<(), Status> {
    given(egress.egress.as_ref(), &field.then("egress")).map(|_| ())
}

fn device(device: &Device, field: &Field) -> Result<(), Status> {
    match given(device.kind.as_ref(), &field.then("kind"))? {
        device::Kind::Block(block) => {
            let at = field.then("block");
            filled(&block.name, &at.then("name"))?;
            filled(&block.disk, &at.then("disk"))
        }
        device::Kind::Net(net) => {
            let at = field.then("net");
            filled(&net.name, &at.then("name"))?;
            filled(&net.network, &at.then("network"))?;
            some_filled(net.address.as_ref(), &at.then("address"))?;
            if let Some(given) = &net.egress {
                egress(given, &at.then("egress"))?;
            }
            each_filled(&net.names, &at.then("names"))
        }
    }
}

macro_rules! ids {
    ($($request:ty => $($field:ident).+;)*) => {$(
        impl Given for $request {
            fn given(&self) -> Result<(), Status> {
                filled(&self.$($field).+, &of(stringify!($($field).+)))
            }
        }
    )*};
}

ids! {
    license::InstallRequest => text;
    machine::GetRequest => machine;
    machine::UpdateRequest => machine;
    machine::RemoveRequest => machine;
    machine::StartRequest => machine;
    machine::StopRequest => machine;
    machine::PauseRequest => machine;
    machine::ResumeRequest => machine;
    machine::HibernateRequest => machine;
    machine::WakeRequest => machine;
    machine::CaptureRequest => machine;
    machine::BackRequest => machine;
    machine::MovingRequest => machine;
    inside::LogsRequest => machine;
    host::GetRequest => host;
    host::UpdateRequest => host;
    host::AllowRequest => host;
    host::ProxyProtocolRequest => host;
    host::ReadyRequest => host;
    host::RemoveRequest => host;
    gateway::GetRequest => gateway;
    gateway::UpdateRequest => gateway;
    gateway::AllowRequest => gateway;
    gateway::RemoveRequest => gateway;
    port::GetRequest => port;
    port::UpdateRequest => port;
    port::AllowRequest => port;
    port::ReleaseRequest => port;
    range::GetRequest => range;
    zone::CreateRequest => domain;
    zone::GetRequest => zone;
    zone::UpdateRequest => zone;
    zone::RemoveRequest => zone;
    certificate::GetRequest => certificate;
    certificate::UpdateRequest => certificate;
    certificate::ReadyRequest => certificate;
    certificate::RenewRequest => certificate;
    certificate::RemoveRequest => certificate;
    issuer::GetRequest => issuer;
    network::GetRequest => network;
    network::UpdateRequest => network;
    network::RemoveRequest => network;
    point::GetRequest => point;
    point::UpdateRequest => point;
    point::ReadyRequest => point;
    point::RemoveRequest => point;
    point::UnpinRequest => point;
    disk::CopyRequest => disk;
    disk::GetRequest => disk;
    disk::UpdateRequest => disk;
    disk::ReadyRequest => disk;
    disk::RemoveRequest => disk;
    disk::UnpinRequest => disk;
    disk::FromUrlRequest => url;
    secret::GetStoreRequest => store;
    secret::UpdateStoreRequest => store;
    secret::RemoveStoreRequest => store;
    secret::ListRequest => store;
    registry::GetRequest => credential;
    registry::RemoveRequest => credential;
    access::PairingRequest => code;
    access::ApproveRequest => code;
    access::PairedRequest => pairing;
    access::GetKeyRequest => key;
    access::UpdateKeyRequest => key;
    access::RevokeKeyRequest => key;
    cluster::DrainRequest => node;
    cluster::ExcludeRequest => node;
    cluster::IncludeRequest => node;
    cluster::LeaveRequest => node;
    cluster::NodeRequest => node;
    cluster::UndrainRequest => node;
    host_service::GetRequest => service;
    guest_service::GetRequest => service;
}

impl Given for machine::CreateRequest {
    fn given(&self) -> Result<(), Status> {
        start(self.start.as_ref(), &of("start"))?;
        for (index, given) in self.devices.iter().enumerate() {
            device(given, &of("devices").at(index))?;
        }
        some_filled(self.on.as_ref(), &of("on"))
    }
}

impl Given for machine::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.on.as_ref(), &of("on"))?;
        some_filled(self.network.as_ref(), &of("network"))?;
        some_filled(self.disk.as_ref(), &of("disk"))
    }
}

impl Given for machine::MoveRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        some_filled(self.to.as_ref(), &of("to"))
    }
}

impl Given for machine::ResizeRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        self.cpus
            .map_or(Ok(()), |cpus| more_than_nothing(cpus.into(), &of("cpus")))?;
        self.memory
            .map_or(Ok(()), |memory| more_than_nothing(memory, &of("memory")))
    }
}

impl Given for machine::PlugRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        device(given(self.device.as_ref(), &of("device"))?, &of("device"))
    }
}

impl Given for machine::UnplugRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        filled(&self.name, &of("name"))
    }
}

impl Given for machine::NamesRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        filled(&self.net, &of("net"))?;
        each_filled(&self.names, &of("names"))
    }
}

impl Given for machine::EgressRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        filled(&self.net, &of("net"))?;
        egress(given(self.egress.as_ref(), &of("egress"))?, &of("egress"))
    }
}

/// The opening of an exec: refused as not given when the first message is
/// not one.
pub fn exec_start(start: Option<&inside::ExecStart>) -> Result<(), Status> {
    let start = given(start, &of("start"))?;
    let at = of("start");
    filled(&start.machine, &at.then("machine"))?;
    let exec = given(start.exec.as_ref(), &at.then("exec"))?;
    let at = at.then("exec");
    if exec.command.is_empty() {
        return Err(not_given(&at.then("command")));
    }
    if exec.env.contains_key("") {
        return Err(not_given(&at.then("env").key("")));
    }
    some_filled(exec.user.as_ref(), &at.then("user"))
}

pub fn join_start(start: Option<&inside::JoinStart>) -> Result<(), Status> {
    let start = given(start, &of("start"))?;
    let at = of("start");
    filled(&start.machine, &at.then("machine"))?;
    filled(&start.exec, &at.then("exec"))
}

/// What is typed into an exec after its opening: a message that says
/// nothing, or an end that is not one, ends the call.
pub fn typed(typed: &inside::Typed) -> Result<&inside::typed::Typed, Status> {
    match given(typed.typed.as_ref(), &of("typed").then("typed"))? {
        inside::typed::Typed::End(false) => Err(not_given(&of("typed").then("end"))),
        typed => Ok(typed),
    }
}

/// The opening of a tunnel.
pub fn tunnel_start(start: Option<&inside::TunnelStart>) -> Result<(), Status> {
    let start = given(start, &of("start"))?;
    let at = of("start");
    filled(&start.machine, &at.then("machine"))?;
    match given(start.to.as_ref(), &at.then("to"))? {
        inside::tunnel_start::To::Port(port) => {
            more_than_nothing(port.port.into(), &at.then("port").then("port"))?;
            some_filled(port.address.as_ref(), &at.then("port").then("address"))
        }
        inside::tunnel_start::To::Socket(socket) => filled(socket, &at.then("socket")),
    }
}

/// The opening of a call to a guest service.
pub fn call_start(start: Option<&inside::CallStart>) -> Result<(), Status> {
    let start = given(start, &of("start"))?;
    let at = of("start");
    filled(&start.machine, &at.then("machine"))?;
    filled(&start.service, &at.then("service"))?;
    filled(&start.method, &at.then("method"))
}

/// The opening of a console: the machine it is of.
pub fn console_start(machine: Option<&String>) -> Result<(), Status> {
    filled(given(machine, &of("machine"))?, &of("machine"))
}

/// A message after a stream's opening that says nothing ends the call.
pub fn more<T>(request: Option<T>) -> Result<T, Status> {
    given(request, &of("request"))
}

/// What a stream carries after its opening, each message read by `read` into
/// what is sent on, or nothing to send: the first message `read` refuses
/// fails what is sent on (it never ends it, so nothing is taken as whole),
/// and its refusal comes out of the refusals, which a call answers with in
/// place of what follows.
pub fn after_opening<T, F>(
    incoming: tonic::Streaming<T>,
    mut read: F,
) -> (crate::reach::Pieces, Refusals)
where
    T: Send + 'static,
    F: FnMut(T) -> Result<Option<Vec<u8>>, Status> + Send + 'static,
{
    use tokio_stream::StreamExt;
    let (refuse, refusals) = tokio::sync::mpsc::channel(1);
    // What comes after a refusal is not read: the stream passed on fails at
    // it, and its passing on stops there.
    let pieces = incoming.filter_map(move |piece| match piece {
        Ok(message) => match read(message) {
            Ok(piece) => piece.map(Ok),
            Err(refusal) => {
                let _ = refuse.try_send(refusal.clone());
                Some(Err(refusal))
            }
        },
        Err(status) => Some(Err(status)),
    });
    (
        Box::pin(pieces),
        tokio_stream::wrappers::ReceiverStream::new(refusals),
    )
}

/// The refusal of a message after a stream's opening, if one came.
pub type Refusals = tokio_stream::wrappers::ReceiverStream<Status>;

/// What a call answers: `answered`, with a refusal of what the caller said
/// put first, as soon as it comes. It ends when `answered` ends, though the
/// caller still holds its side open; a refusal that would come after is
/// dropped.
pub fn answering<A>(
    answered: impl tokio_stream::Stream<Item = Result<A, Status>> + Send + 'static,
    refusals: Refusals,
) -> Answering<A> {
    Answering {
        answered: Some(Box::pin(answered)),
        refusals: Some(refusals),
    }
}

type Answered<A> = std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<A, Status>> + Send>>;

pub struct Answering<A> {
    answered: Option<Answered<A>>,
    refusals: Option<Refusals>,
}

impl<A> tokio_stream::Stream for Answering<A> {
    type Item = Result<A, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        if let Some(refusals) = self.refusals.as_mut() {
            match std::pin::Pin::new(refusals).poll_next(context) {
                Poll::Ready(Some(refused)) => {
                    self.answered = None;
                    self.refusals = None;
                    return Poll::Ready(Some(Err(refused)));
                }
                Poll::Ready(None) => self.refusals = None,
                Poll::Pending => {}
            }
        }
        let Some(answered) = self.answered.as_mut() else {
            return Poll::Ready(None);
        };
        match answered.as_mut().poll_next(context) {
            Poll::Ready(Some(answer)) => Poll::Ready(Some(answer)),
            Poll::Ready(None) => {
                self.answered = None;
                self.refusals = None;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// The opening of a write.
pub fn write_start(start: Option<&fs::WriteStart>) -> Result<(), Status> {
    let start = given(start, &of("start"))?;
    let at = of("start");
    filled(&start.machine, &at.then("machine"))?;
    bytes_filled(&start.path, &at.then("path"))?;
    some_filled(start.user.as_ref(), &at.then("user"))
}

impl Given for inside::EnvironmentRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        self.environment
            .as_ref()
            .map_or(Ok(()), |given| environment(given, &of("environment")))
    }
}

impl Given for inside::ServicesRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        services(&self.services, &of("services"))
    }
}

macro_rules! fs_paths {
    ($($request:ty),* $(,)?) => {$(
        impl Given for $request {
            fn given(&self) -> Result<(), Status> {
                filled(&self.machine, &of("machine"))?;
                bytes_filled(&self.path, &of("path"))?;
                some_filled(self.user.as_ref(), &of("user"))
            }
        }
    )*};
}

fs_paths!(
    fs::ReadRequest,
    fs::StatRequest,
    fs::ListRequest,
    fs::MkdirRequest,
    fs::RemoveRequest,
    fs::RealpathRequest,
);

impl Given for fs::RenameRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.machine, &of("machine"))?;
        bytes_filled(&self.from, &of("from"))?;
        bytes_filled(&self.to, &of("to"))?;
        some_filled(self.user.as_ref(), &of("user"))
    }
}

fn certificate_choice(choice: &host::CertificateChoice, field: &Field) -> Result<(), Status> {
    match given(choice.choice.as_ref(), &field.then("choice"))? {
        host::certificate_choice::Choice::Certificate(id) => filled(id, &field.then("certificate")),
        host::certificate_choice::Choice::Issuer(name) => filled(name, &field.then("issuer")),
    }
}

impl Given for host::CreateRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.hostname, &of("hostname"))?;
        if let Some(to) = &self.to {
            host_target(to, &of("to"))?;
        }
        self.certificate.as_ref().map_or(Ok(()), |choice| {
            certificate_choice(choice, &of("certificate"))
        })
    }
}

impl Given for host::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.machine.as_ref(), &of("machine"))?;
        some_filled(self.certificate.as_ref(), &of("certificate"))
    }
}

impl Given for host::PointRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.host, &of("host"))?;
        self.to
            .as_ref()
            .map_or(Ok(()), |to| host_target(to, &of("to")))
    }
}

impl Given for host::CertifyRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.host, &of("host"))?;
        certificate_choice(
            given(self.certificate.as_ref(), &of("certificate"))?,
            &of("certificate"),
        )
    }
}

impl Given for gateway::CreateRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.range, &of("range"))?;
        some_filled(self.address.as_ref(), &of("address"))?;
        if let Some(port) = &self.port {
            port_or_range(port, &of("port"))?;
        }
        some_filled(self.to.as_ref(), &of("to"))?;
        for (index, key) in self.keys.iter().enumerate() {
            let at = of("keys").at(index);
            filled(&key.key, &at.then("key"))?;
            each_filled(&key.users, &at.then("users"))?;
        }
        Ok(())
    }
}

impl Given for gateway::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.range.as_ref(), &of("range"))?;
        some_filled(self.machine.as_ref(), &of("machine"))
    }
}

impl Given for gateway::PointRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.gateway, &of("gateway"))?;
        some_filled(self.to.as_ref(), &of("to"))
    }
}

impl Given for gateway::AuthorizeRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.gateway, &of("gateway"))?;
        filled(&self.key, &of("key"))?;
        each_filled(&self.users, &of("users"))
    }
}

impl Given for gateway::RevokeRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.gateway, &of("gateway"))?;
        filled(&self.key, &of("key"))
    }
}

impl Given for port::AllocateRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.range, &of("range"))?;
        some_filled(self.address.as_ref(), &of("address"))?;
        if let Some(port) = &self.port {
            port_or_range(port, &of("port"))?;
        }
        self.to.as_ref().map_or(Ok(()), |to| target(to, &of("to")))
    }
}

impl Given for port::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.range.as_ref(), &of("range"))?;
        some_filled(self.machine.as_ref(), &of("machine"))
    }
}

impl Given for port::PointRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.port, &of("port"))?;
        self.to.as_ref().map_or(Ok(()), |to| target(to, &of("to")))
    }
}

impl Given for zone::SetRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.zone, &of("zone"))?;
        filled(&self.name, &of("name"))?;
        if self.values.is_empty() {
            return Err(not_given(&of("values")));
        }
        more_than_nothing(self.ttl, &of("ttl"))
    }
}

impl Given for zone::UnsetRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.zone, &of("zone"))?;
        filled(&self.name, &of("name"))
    }
}

impl Given for certificate::GivenRequest {
    fn given(&self) -> Result<(), Status> {
        secret_given(self.certificate.as_ref(), &of("certificate"))?;
        secret_given(self.key.as_ref(), &of("key"))
    }
}

impl Given for certificate::IssueRequest {
    fn given(&self) -> Result<(), Status> {
        if self.hostnames.is_empty() {
            return Err(not_given(&of("hostnames")));
        }
        each_filled(&self.hostnames, &of("hostnames"))?;
        filled(&self.issuer, &of("issuer"))
    }
}

impl Given for certificate::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.issuer.as_ref(), &of("issuer"))?;
        some_filled(self.covering.as_ref(), &of("covering"))
    }
}

impl Given for network::CreateRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.range.as_ref(), &of("range"))
    }
}

impl Given for point::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.of.as_ref(), &of("of"))
    }
}

impl Given for disk::CreateRequest {
    fn given(&self) -> Result<(), Status> {
        more_than_nothing(self.size, &of("size"))
    }
}

impl Given for disk::FromImageRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.image, &of("image"))?;
        if let Some(credentials) = &self.credentials {
            let at = of("credentials");
            filled(&credentials.username, &at.then("username"))?;
            match given(credentials.password.as_ref(), &at.then("password"))? {
                disk::credentials::Password::Text(_) => {}
                disk::credentials::Password::Secret(secret) => {
                    secret_ref(secret, &at.then("secret"))?;
                }
            }
        }
        some_filled(self.credential.as_ref(), &of("credential"))
    }
}

impl Given for disk::PinRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.disk, &of("disk"))?;
        each_filled(&self.on, &of("on"))
    }
}

impl Given for point::PinRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.point, &of("point"))?;
        each_filled(&self.on, &of("on"))
    }
}

impl Given for disk::GrowRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.disk, &of("disk"))?;
        more_than_nothing(self.size, &of("size"))
    }
}

fn secrets_named<V>(secrets: &std::collections::HashMap<String, V>) -> Result<(), Status> {
    match secrets.contains_key("") {
        true => Err(not_given(&of("secrets").key(""))),
        false => Ok(()),
    }
}

impl Given for secret::CreateStoreRequest {
    fn given(&self) -> Result<(), Status> {
        secrets_named(&self.secrets)
    }
}

impl Given for secret::SetRequest {
    fn given(&self) -> Result<(), Status> {
        secret_given(self.secret.as_ref(), &of("secret"))
    }
}

impl Given for secret::SetAllRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.store, &of("store"))?;
        if self.secrets.is_empty() {
            return Err(not_given(&of("secrets")));
        }
        secrets_named(&self.secrets)
    }
}

impl Given for secret::RemoveRequest {
    fn given(&self) -> Result<(), Status> {
        secret_given(self.secret.as_ref(), &of("secret"))
    }
}

impl Given for secret::GetRequest {
    fn given(&self) -> Result<(), Status> {
        secret_given(self.secret.as_ref(), &of("secret"))
    }
}

impl Given for registry::CreateRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.registry, &of("registry"))?;
        filled(&self.username, &of("username"))?;
        match given(self.password.as_ref(), &of("password"))? {
            registry::create_request::Password::Text(_) => Ok(()),
            registry::create_request::Password::Secret(secret) => secret_ref(secret, &of("secret")),
        }
    }
}

impl Given for registry::ListRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.registry.as_ref(), &of("registry"))
    }
}

impl Given for registry::UpdateRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.credential, &of("credential"))?;
        some_filled(self.username.as_ref(), &of("username"))?;
        match &self.password {
            Some(registry::update_request::Password::Secret(secret)) => {
                secret_ref(secret, &of("secret"))
            }
            Some(registry::update_request::Password::Text(_)) | None => Ok(()),
        }
    }
}

impl Given for access::FinishRequest {
    fn given(&self) -> Result<(), Status> {
        filled(&self.attempt, &of("attempt"))?;
        filled(&self.answer, &of("answer"))
    }
}

impl Given for cluster::JoinRequest {
    fn given(&self) -> Result<(), Status> {
        let node: &Learner = given(self.node.as_ref(), &of("node"))?;
        let (name, at, which) = match given(node.kind.as_ref(), &of("node").then("kind"))? {
            learner::Kind::Ingress(ingress) => (&ingress.name, &ingress.at, "ingress"),
            learner::Kind::Worker(worker) => (&worker.name, &worker.at, "worker"),
        };
        filled(name, &of("node").then(which).then("name"))?;
        if name.len() > crate::failure::LONGEST_NODE_NAME {
            return Err(crate::failure::node_name_too_long(name.len()));
        }
        filled(at, &of("node").then(which).then("at"))?;
        if which == "worker" && at.parse::<std::net::Ipv4Addr>().is_err() {
            return Err(crate::failure::worker_not_at_an_ipv4_address(at));
        }
        if let Some(applies) = &self.applies {
            more_than_nothing(applies.from.into(), &of("applies").then("from"))?;
            more_than_nothing(applies.to.into(), &of("applies").then("to"))?;
        }
        Ok(())
    }
}

impl Given for cluster::EventsRequest {
    fn given(&self) -> Result<(), Status> {
        some_filled(self.machine.as_ref(), &of("machine"))?;
        some_filled(self.node.as_ref(), &of("node"))
    }
}
