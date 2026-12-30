use std::collections::HashMap;
use std::fmt;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::sync::Arc;

use russh::keys::PublicKey;
use russh::server::{Auth, ChannelOpenHandle, Msg, PublicKeyOffer, Session, VerifiedPublicKey};
use russh::{Channel, ChannelId, Disconnect};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use virtax_machine::{MachineId, Phase};

use super::forward;
use super::inside::{Backend, Init, Place};
use super::session;
use crate::state::{GatewayId, Learned, SshKeyId, View};

pub struct Connection {
    gateway: GatewayId,
    learned: Learned,
    backend: Backend,
    /// The client's address, as the connection came from it: asked of the
    /// gateway's `from` for as long as the session lasts.
    peer: std::net::IpAddr,
    signed: Option<Signed>,
    forwards: HashMap<(String, u32), CancellationToken>,
    socket_forwards: HashMap<String, CancellationToken>,
    /// Whether init in the machine makes forwards as a user, once asked.
    knows_users: Option<bool>,
    ends: CancellationToken,
    /// Cancelled once the client has signed in: a connection that has not
    /// by [`SIGN_IN_WITHIN`] after it arrived is ended.
    signed_in: CancellationToken,
}

/// How long a connection has to sign in, from when it arrived: one that
/// says nothing, stalls in its key exchange or tries keys past it is ended.
const SIGN_IN_WITHIN: std::time::Duration = std::time::Duration::from_secs(120);

/// How long a connection ended for not signing in is given to be told why
/// before its socket is shut.
const TOLD_WITHIN: std::time::Duration = std::time::Duration::from_secs(1);

/// What a session whose user is not root is told of a socket forward into a
/// machine whose init would make it as root.
const STARTED_AGAIN: &str = "the machine has to be started again before a socket can be forwarded for a user other than root";

fn is_root(user: &str) -> bool {
    matches!(user, "root" | "0")
}

#[derive(Debug, Clone)]
pub struct Signed {
    /// The client's address.
    pub peer: std::net::IpAddr,
    pub user: String,
    pub key: SshKeyId,
    pub machine: MachineId,
    pub init: Init,
    /// This node's view, by which a broken command is joined again where
    /// the machine is.
    pub learned: Learned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resting {
    Stopped,
    Paused,
    Hibernated,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended {
    GatewayGone,
    PointsElsewhere,
    KeyTaken,
    AddressNotAllowed,
    UserNotAllowed(String),
    MachineGone(MachineId),
    Machine(MachineId, Resting),
    NodeStopping,
    NotSignedIn,
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GatewayGone => f.write_str("the gateway is gone"),
            Self::PointsElsewhere => f.write_str("the gateway points elsewhere now"),
            Self::KeyTaken => f.write_str("the key is no longer one of the gateway's keys"),
            Self::AddressNotAllowed => {
                f.write_str("the gateway no longer allows the client's address")
            }
            Self::UserNotAllowed(user) => write!(f, "the key may no longer sign in as {user}"),
            Self::MachineGone(machine) => write!(f, "the machine {machine} is gone"),
            Self::Machine(machine, Resting::Stopped) => {
                write!(f, "the machine {machine} is stopped")
            }
            Self::Machine(machine, Resting::Paused) => write!(f, "the machine {machine} is paused"),
            Self::Machine(machine, Resting::Hibernated) => {
                write!(f, "the machine {machine} is hibernated")
            }
            Self::NodeStopping => f.write_str("the ingress node is stopping"),
            Self::NotSignedIn => f.write_str("not signed in within two minutes"),
        }
    }
}

impl Connection {
    pub fn new(
        gateway: GatewayId,
        peer: std::net::IpAddr,
        learned: Learned,
        backend: Backend,
    ) -> Self {
        Self {
            gateway,
            learned,
            backend,
            peer,
            signed: None,
            forwards: HashMap::new(),
            socket_forwards: HashMap::new(),
            knows_users: None,
            ends: CancellationToken::new(),
            signed_in: CancellationToken::new(),
        }
    }

    fn may_sign_in(&self, user: &str, offered: &PublicKey) -> Option<(SshKeyId, MachineId)> {
        let view = self.learned.borrow();
        let gateway = view
            .gateways
            .iter()
            .find(|gateway| gateway.id == self.gateway)?;
        let machine = gateway.to.clone()?;
        let key = gateway.keys.iter().find(|key| {
            PublicKey::from_openssh(&key.key)
                .is_ok_and(|known| known.key_data() == offered.key_data())
                && key
                    .users
                    .as_ref()
                    .is_none_or(|users| users.iter().any(|allowed| allowed == user))
        })?;
        Some((key.id.clone(), machine))
    }

    fn signed(&self) -> Result<&Signed, russh::Error> {
        self.signed.as_ref().ok_or(russh::Error::NotAuthenticated)
    }

    /// Whether a socket may be forwarded for this session: always for root;
    /// for another user only when init in the machine makes it as that user,
    /// which is asked once per connection.
    async fn socket_forwards_made_as_the_user(&mut self) -> Result<bool, russh::Error> {
        let signed = self.signed()?;
        if is_root(&signed.user) {
            return Ok(true);
        }
        if let Some(knows) = self.knows_users {
            return Ok(knows);
        }
        let knows = signed.init.knows_users().await;
        self.knows_users = Some(knows);
        Ok(knows)
    }
}

pub fn standing(view: &View, gateway: &GatewayId, signed: &Signed) -> Result<(), Ended> {
    let gateway = view
        .gateways
        .iter()
        .find(|known| &known.id == gateway)
        .ok_or(Ended::GatewayGone)?;
    if gateway.to.as_ref() != Some(&signed.machine) {
        return Err(Ended::PointsElsewhere);
    }
    if !crate::addresses::allowed(gateway.from.as_deref(), signed.peer) {
        return Err(Ended::AddressNotAllowed);
    }
    let key = gateway
        .keys
        .iter()
        .find(|key| key.id == signed.key)
        .ok_or(Ended::KeyTaken)?;
    if !key
        .users
        .as_ref()
        .is_none_or(|users| users.iter().any(|allowed| allowed == &signed.user))
    {
        return Err(Ended::UserNotAllowed(signed.user.clone()));
    }
    let machine = view
        .machine(&signed.machine)
        .ok_or_else(|| Ended::MachineGone(signed.machine.clone()))?;
    let resting = match machine.phase {
        Phase::Running => return Ok(()),
        Phase::Stopped if machine.landing() => return Ok(()),
        Phase::Stopped => Resting::Stopped,
        Phase::Paused => Resting::Paused,
        Phase::Hibernated => Resting::Hibernated,
    };
    Err(Ended::Machine(signed.machine.clone(), resting))
}

/// How long a session waits for its machine to run where it lands.
pub const LANDING: std::time::Duration = std::time::Duration::from_secs(60);

/// Waits while the machine is between two workers, or starting, for at most
/// `patience`: whether it runs now.
pub async fn running(
    learned: &Learned,
    machine: &MachineId,
    patience: std::time::Duration,
) -> bool {
    let mut learned = learned.clone();
    tokio::time::timeout(patience, async {
        loop {
            let landing = {
                let view = learned.borrow_and_update();
                match view.machine(machine) {
                    Some(found) if found.phase == Phase::Running => return true,
                    Some(found) => found.landing(),
                    None => false,
                }
            };
            if !landing || learned.changed().await.is_err() {
                return false;
            }
        }
    })
    .await
    .unwrap_or(false)
}

pub async fn connection(
    config: Arc<russh::server::Config>,
    socket: TcpStream,
    handler: Connection,
    stop: CancellationToken,
) {
    let until = tokio::time::Instant::now() + SIGN_IN_WITHIN;
    let _active = crate::metered::Active::enter(crate::metered::Kind::Gateway);
    let ends = handler.ends.clone();
    let gateway = handler.gateway.clone();
    let peer = handler.peer;
    let signed_in = handler.signed_in.clone();
    // The socket itself, to shut once the time to sign in is up: russh's
    // own disconnect is not heard by a session still in its key exchange.
    let held = match shut_later(&socket) {
        Ok(held) => held,
        Err(error) => {
            tracing::warn!(%gateway, %error, "a connection cannot be held to its time to sign in");
            return;
        }
    };
    let began = tokio::select! {
        began = russh::server::run_stream(config, socket, handler) => began,
        () = tokio::time::sleep_until(until) => {
            crate::metered::connected(crate::metered::Kind::Gateway, false);
            tracing::info!(%gateway, %peer, reason = %Ended::NotSignedIn, "ending the connection");
            return;
        }
    };
    let running = match began {
        Ok(running) => running,
        Err(error) => {
            crate::metered::connected(crate::metered::Kind::Gateway, false);
            tracing::debug!(%gateway, %error, "the connection ended before it began");
            return;
        }
    };
    let handle = running.handle();
    let stopping = async {
        stop.cancelled().await;
        let _ = handle
            .disconnect(
                Disconnect::ByApplication,
                Ended::NodeStopping.to_string(),
                String::new(),
            )
            .await;
        std::future::pending::<()>().await;
    };
    let unsigned = async {
        tokio::select! {
            () = signed_in.cancelled() => std::future::pending::<()>().await,
            () = tokio::time::sleep_until(until) => {}
        }
        tracing::info!(%gateway, %peer, reason = %Ended::NotSignedIn, "ending the connection");
        let _ = tokio::time::timeout(
            TOLD_WITHIN,
            handle.disconnect(
                Disconnect::ByApplication,
                Ended::NotSignedIn.to_string(),
                String::new(),
            ),
        )
        .await;
        tokio::time::sleep(TOLD_WITHIN).await;
        shut(&held);
        std::future::pending::<()>().await;
    };
    let mut ok = true;
    tokio::select! {
        ended = running => if let Err(error) = ended {
            ok = false;
            tracing::debug!(%gateway, %error, "the connection ended");
        },
        () = stopping => {}
        () = unsigned => {}
    }
    crate::metered::connected(crate::metered::Kind::Gateway, ok);
    ends.cancel();
}

/// A second descriptor of `socket`'s own connection, to shut it by
/// ([`shut`]) while russh holds the first.
fn shut_later(socket: &TcpStream) -> std::io::Result<OwnedFd> {
    socket.as_fd().try_clone_to_owned()
}

/// Shuts the connection `held` is a descriptor of, both ways: whatever holds
/// it reads its end and can send nothing more.
fn shut(held: &OwnedFd) {
    let _ = nix::sys::socket::shutdown(held.as_raw_fd(), nix::sys::socket::Shutdown::Both);
}

async fn watch(
    gateway: GatewayId,
    signed: Signed,
    mut learned: Learned,
    handle: russh::server::Handle,
    ends: CancellationToken,
) {
    loop {
        tokio::select! {
            () = ends.cancelled() => return,
            changed = learned.changed() => if changed.is_err() {
                return;
            },
        }
        let standing = standing(&learned.borrow_and_update(), &gateway, &signed);
        if let Err(ended) = standing {
            tracing::info!(%gateway, user = signed.user, reason = %ended, "ending the connection");
            let _ = handle
                .disconnect(Disconnect::ByApplication, ended.to_string(), String::new())
                .await;
            return;
        }
    }
}

fn place(host: &str, port: u32) -> Option<Place> {
    let port = u16::try_from(port).ok()?;
    let address = match host {
        "localhost" => None,
        "" | "*" | "0.0.0.0" => Some("0.0.0.0".to_owned()),
        "::" => Some("::".to_owned()),
        other => Some(other.to_owned()),
    };
    Some(Place::Port { port, address })
}

impl russh::server::Handler for Connection {
    type Error = russh::Error;

    async fn auth_publickey_offered(
        &mut self,
        user: &str,
        offer: PublicKeyOffer<'_>,
    ) -> Result<Auth, Self::Error> {
        Ok(match self.may_sign_in(user, offer.public_key) {
            Some(_) => Auth::Accept,
            None => Auth::reject(),
        })
    }

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<Auth, Self::Error> {
        let Some((key, machine)) = self.may_sign_in(user, key.public_key) else {
            tracing::info!(gateway = %self.gateway, user, "sign-in refused");
            return Ok(Auth::reject());
        };
        tracing::info!(gateway = %self.gateway, user, %key, "signed in");
        self.signed_in.cancel();
        self.signed = Some(Signed {
            peer: self.peer,
            user: user.to_owned(),
            key,
            init: self.backend.init(&machine),
            machine,
            learned: self.learned.clone(),
        });
        Ok(Auth::Accept)
    }

    async fn auth_succeeded(&mut self, session: &mut Session) -> Result<(), Self::Error> {
        let signed = self.signed()?.clone();
        running(&self.learned, &signed.machine, LANDING).await;
        let standing = standing(&self.learned.borrow(), &self.gateway, &signed);
        if let Err(ended) = standing {
            tracing::info!(gateway = %self.gateway, user = signed.user, reason = %ended, "turned away");
            session.disconnect(Disconnect::ByApplication, &ended.to_string(), "")?;
            return Ok(());
        }
        tokio::spawn(watch(
            self.gateway.clone(),
            signed,
            self.learned.clone(),
            session.handle(),
            self.ends.clone(),
        ));
        Ok(())
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let signed = self.signed()?.clone();
        reply.accept().await;
        tokio::spawn(session::run(
            channel,
            signed,
            session.handle(),
            self.ends.child_token(),
        ));
        Ok(())
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host_to_connect: &str,
        port_to_connect: u32,
        _originator_address: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let signed = self.signed()?;
        let (init, user) = (signed.init.clone(), signed.user.clone());
        let Some(to) = place(host_to_connect, port_to_connect) else {
            reply.reject(russh::ChannelOpenFailure::ConnectFailed).await;
            return Ok(());
        };
        tokio::spawn(forward::tunnel(
            init,
            to,
            user,
            channel,
            reply,
            self.ends.clone(),
        ));
        Ok(())
    }

    async fn channel_open_direct_streamlocal(
        &mut self,
        channel: Channel<Msg>,
        socket_path: &str,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if !self.socket_forwards_made_as_the_user().await? {
            tracing::info!(gateway = %self.gateway, socket_path, "cannot forward: {STARTED_AGAIN}");
            reply
                .reject(russh::ChannelOpenFailure::AdministrativelyProhibited)
                .await;
            return Ok(());
        }
        let signed = self.signed()?;
        tokio::spawn(forward::tunnel(
            signed.init.clone(),
            Place::Socket(socket_path.to_owned()),
            signed.user.clone(),
            channel,
            reply,
            self.ends.clone(),
        ));
        Ok(())
    }

    async fn pty_request(
        &mut self,
        channel: ChannelId,
        _term: &str,
        _col_width: u32,
        _row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _modes: &[(russh::Pty, u32)],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.channel_success(channel)
    }

    async fn env_request(
        &mut self,
        channel: ChannelId,
        _variable_name: &str,
        _variable_value: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.channel_success(channel)
    }

    async fn shell_request(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.channel_success(channel)
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        _data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.channel_success(channel)
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        match session::Subsystem::parse(name) {
            Some(_) => session.channel_success(channel),
            None => session.channel_failure(channel),
        }
    }

    async fn agent_request(
        &mut self,
        _channel: ChannelId,
        _session: &mut Session,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }

    async fn tcpip_forward(
        &mut self,
        address: &str,
        port: &mut u32,
        session: &mut Session,
    ) -> Result<bool, Self::Error> {
        let signed = self.signed()?;
        let (init, user) = (signed.init.clone(), signed.user.clone());
        let Some(at) = place(address, *port).filter(|_| *port != 0) else {
            return Ok(false);
        };
        let arrivals = match init.listen(at, Some(user)).await {
            Ok(arrivals) => arrivals,
            Err(error) => {
                tracing::info!(gateway = %self.gateway, address, port, %error, "cannot forward");
                return Ok(false);
            }
        };
        let forwarding = self.ends.child_token();
        tokio::spawn(forward::back(
            init,
            arrivals,
            forward::Back::Port {
                address: address.to_owned(),
                port: *port,
            },
            session.handle(),
            forwarding.clone(),
            self.ends.clone(),
        ));
        if let Some(before) = self
            .forwards
            .insert((address.to_owned(), *port), forwarding)
        {
            before.cancel();
        }
        Ok(true)
    }

    async fn streamlocal_forward(
        &mut self,
        socket_path: &str,
        session: &mut Session,
    ) -> Result<bool, Self::Error> {
        if !self.socket_forwards_made_as_the_user().await? {
            tracing::info!(gateway = %self.gateway, socket_path, "cannot forward: {STARTED_AGAIN}");
            return Ok(false);
        }
        let signed = self.signed()?;
        let (init, user) = (signed.init.clone(), signed.user.clone());
        let arrivals = match init
            .listen(Place::Socket(socket_path.to_owned()), Some(user))
            .await
        {
            Ok(arrivals) => arrivals,
            Err(error) => {
                tracing::info!(gateway = %self.gateway, socket_path, %error, "cannot forward");
                return Ok(false);
            }
        };
        let forwarding = self.ends.child_token();
        tokio::spawn(forward::back(
            init,
            arrivals,
            forward::Back::Socket(socket_path.to_owned()),
            session.handle(),
            forwarding.clone(),
            self.ends.clone(),
        ));
        if let Some(before) = self
            .socket_forwards
            .insert(socket_path.to_owned(), forwarding)
        {
            before.cancel();
        }
        Ok(true)
    }

    async fn cancel_streamlocal_forward(
        &mut self,
        socket_path: &str,
        _session: &mut Session,
    ) -> Result<bool, Self::Error> {
        Ok(match self.socket_forwards.remove(socket_path) {
            Some(forwarding) => {
                forwarding.cancel();
                true
            }
            None => false,
        })
    }

    async fn cancel_tcpip_forward(
        &mut self,
        address: &str,
        port: u32,
        _session: &mut Session,
    ) -> Result<bool, Self::Error> {
        Ok(match self.forwards.remove(&(address.to_owned(), port)) {
            Some(forwarding) => {
                forwarding.cancel();
                true
            }
            None => false,
        })
    }
}
