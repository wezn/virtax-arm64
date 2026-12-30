use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::Accepted;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::StartHandshake;

use super::control::Controls;
use super::forward::{self, Forwarding, Upstream};
use super::hello::{self, Hello, NoHello};
use super::machine::{self, Preface, Unanswered};
use super::preface::Ends;
use super::standing::{Holds, Lost, OwnStanding, Standing};
use super::wake::Wakes;
use crate::addresses;
use crate::state::{
    Certificate, CertificateId, DnsName, Host, Learned, Mode, NotAName, OwnName, Program, Served,
    View,
};

#[derive(Debug, thiserror::Error)]
enum Refused {
    #[error(transparent)]
    NoHello(#[from] NoHello),
    #[error("the caller asked for no name")]
    NoName,
    #[error(transparent)]
    NotAName(#[from] NotAName),
    #[error("no host is called {0}")]
    NoHost(DnsName),
    #[error("{caller} may not connect to {name}")]
    NotFrom { caller: IpAddr, name: DnsName },
    #[error("certificate {0} is not in the state")]
    NoCertificate(CertificateId),
    #[error("certificate {id} cannot be used")]
    Unusable {
        id: CertificateId,
        #[source]
        why: Unusable,
    },
    #[error(transparent)]
    Unanswered(#[from] Unanswered),
    #[error(transparent)]
    Lost(#[from] Lost),
    #[error("the TLS handshake failed")]
    Handshake(#[source] io::Error),
    #[error("the caller did not finish its TLS handshake within {0:?}")]
    Slow(std::time::Duration),
    #[error("the connection broke")]
    Broken(#[source] io::Error),
    #[error("the caller left while its host held it")]
    Left,
}

#[derive(Debug, thiserror::Error)]
enum Unusable {
    #[error(transparent)]
    Pem(#[from] rustls::pki_types::pem::Error),
    #[error(transparent)]
    Tls(#[from] rustls::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Inside {
    Http,
    Grpc,
    Bytes,
}

pub async fn connection(
    stream: TcpStream,
    ends: Ends,
    learned: Learned,
    controls: Controls,
    wakes: Wakes,
    admitted: super::bounds::Admitted,
) {
    if let Err(refused) = handle(stream, ends, learned, controls, wakes, admitted).await {
        tracing::debug!(caller = %ends.caller, error = ?anyhow::Error::from(refused), "a connection to port 443 ended");
    }
}

async fn handle(
    mut stream: TcpStream,
    ends: Ends,
    learned: Learned,
    controls: Controls,
    wakes: Wakes,
    admitted: super::bounds::Admitted,
) -> Result<(), Refused> {
    // From the connection's first moment: its ClientHello and its whole
    // handshake within the bound, or it is closed.
    let by = tokio::time::Instant::now() + super::bounds::SHOW_WITHIN;
    let Hello { accepted, seen } = hello::read(&mut stream).await?;
    let name: DnsName = accepted
        .client_hello()
        .server_name()
        .ok_or(Refused::NoName)?
        .parse()?;
    let view = learned.borrow().clone();
    let Some(served) = view.served_for(&name) else {
        return Err(Refused::NoHost(name));
    };
    let allowed = match served {
        Served::Own(own) => own.from.as_deref(),
        Served::Host(host) => host.from.as_deref(),
    };
    if !addresses::allowed(allowed, ends.caller.ip()) {
        return Err(Refused::NotFrom {
            caller: ends.caller.ip().to_canonical(),
            name,
        });
    }
    match served {
        Served::Own(own) => {
            let own = own.clone();
            let config = server_config(
                &view,
                &own.certificate,
                own.hostname.as_str(),
                match own.program {
                    Program::Api => Inside::Grpc,
                    Program::Console => Inside::Http,
                },
            )?;
            drop(view);
            own_name(
                stream, accepted, config, by, ends, own, learned, controls, admitted,
            )
            .await
        }
        Served::Host(host) => {
            let host = host.clone();
            let res = hosted(
                stream, accepted, seen, by, ends, view, host, learned, name, wakes, admitted,
            )
            .await;
            crate::metered::connected(crate::metered::Kind::Host, res.is_ok());
            res
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "one connection's parts, passed on once"
)]
async fn own_name(
    stream: TcpStream,
    accepted: Accepted,
    config: Arc<ServerConfig>,
    by: tokio::time::Instant,
    ends: Ends,
    own: OwnName,
    learned: Learned,
    controls: Controls,
    admitted: super::bounds::Admitted,
) -> Result<(), Refused> {
    match own.program {
        Program::Api => {
            let mut tls = handshake(accepted, stream, config, by).await?;
            let carried = learned.borrow().carries_callers;
            let mut control = controls.dial_api(ends, carried).await?;
            let holding = OwnStanding::new(learned, own.hostname, Program::Api, ends.caller.ip());
            tokio::select! {
                biased;
                lost = holding.lost() => {
                    tracing::info!(reason = %lost, "ending a connection to the control API");
                    Ok(())
                }
                copied = copy(&mut tls, &mut control) => copied,
            }
        }
        Program::Console => {
            let tls = handshake(accepted, stream, config, by).await?;
            let holding = OwnStanding::new(
                learned.clone(),
                own.hostname.clone(),
                Program::Console,
                ends.caller.ip(),
            );
            forward::serve(
                tls,
                Forwarding::new(
                    learned,
                    Upstream::Console(controls, holding),
                    Preface::Nothing,
                    ends.caller.ip(),
                    own.hostname,
                    admitted,
                ),
            )
            .await;
            Ok(())
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "one connection's parts, passed on once"
)]
async fn hosted(
    mut stream: TcpStream,
    accepted: Accepted,
    seen: Vec<u8>,
    by: tokio::time::Instant,
    ends: Ends,
    view: Arc<View>,
    host: Host,
    learned: Learned,
    name: DnsName,
    wakes: Wakes,
    admitted: super::bounds::Admitted,
) -> Result<(), Refused> {
    let _active = crate::metered::Active::enter(crate::metered::Kind::Host);
    let preface = Preface::of(host.proxy_protocol, ends);
    match &host.mode {
        Mode::Pass => {
            drop(view);
            let standing = Standing::new(learned.clone(), name, ends.caller.ip(), &host);
            let holds = Holds::Target(host.to.clone());
            let mut machine = unless_lost(&standing, &holds, async {
                let at = reached(&wakes, &learned, &host, &stream).await?;
                Ok(machine::dial(at, preface).await?)
            })
            .await?;
            standing.still(&holds)?;
            machine.write_all(&seen).await.map_err(Refused::Broken)?;
            held(&mut stream, &mut machine, &standing, holds, &host).await?;
        }
        Mode::Tls { certificate } => {
            let config = server_config(
                &view,
                certificate,
                &host.hostname.to_string(),
                Inside::Bytes,
            )?;
            drop(view);
            // Its TLS first: a caller that has not finished its handshake
            // wakes no machine and reaches none.
            let mut tls = handshake(accepted, stream, config, by).await?;
            let standing = Standing::new(learned.clone(), name, ends.caller.ip(), &host);
            let holds = Holds::Target(host.to.clone());
            let mut machine = unless_lost(&standing, &holds, async {
                let at = reached(&wakes, &learned, &host, tls.get_ref().0).await?;
                Ok(machine::dial(at, preface).await?)
            })
            .await?;
            standing.still(&holds)?;
            held(&mut tls, &mut machine, &standing, holds, &host).await?;
        }
        Mode::Http { certificate } => {
            let config =
                server_config(&view, certificate, &host.hostname.to_string(), Inside::Http)?;
            drop(view);
            let tls = handshake(accepted, stream, config, by).await?;
            let standing = Standing::new(learned.clone(), name.clone(), ends.caller.ip(), &host);
            forward::serve(
                tls,
                Forwarding::new(
                    learned,
                    Upstream::Machine { standing, wakes },
                    preface,
                    ends.caller.ip(),
                    name,
                    admitted,
                ),
            )
            .await;
        }
    }
    Ok(())
}

/// The caller's TLS handshake, finished `by` the connection's bound or not
/// at all.
async fn handshake(
    accepted: Accepted,
    stream: TcpStream,
    config: Arc<ServerConfig>,
    by: tokio::time::Instant,
) -> Result<tokio_rustls::server::TlsStream<TcpStream>, Refused> {
    match tokio::time::timeout_at(
        by,
        StartHandshake::from_parts(accepted, stream).into_stream(config),
    )
    .await
    {
        Ok(shaken) => shaken.map_err(Refused::Handshake),
        Err(_) => Err(Refused::Slow(super::bounds::SHOW_WITHIN)),
    }
}

/// Does what comes before a connection's bytes pass, waking its machine and
/// dialing it, unless the connection stops holding first: nothing more is
/// sent towards the machine once it has.
async fn unless_lost<T>(
    standing: &Standing,
    holds: &Holds,
    work: impl Future<Output = Result<T, Refused>>,
) -> Result<T, Refused> {
    tokio::select! {
        biased;
        lost = standing.lost(holds.clone()) => Err(Refused::Lost(lost)),
        done = work => done,
    }
}

/// Where the host's machine is reached, unless the caller leaves while it is
/// held: a caller that is gone gives its place among those held back at once.
async fn reached(
    wakes: &Wakes,
    learned: &Learned,
    host: &Host,
    stream: &TcpStream,
) -> Result<SocketAddr, Refused> {
    tokio::select! {
        at = wakes.reach(learned, host) => Ok(at.map_err(Unanswered::from)?),
        left = gone(stream) => Err(left),
    }
}

/// Ends once the caller has gone: its end, or an error. Bytes it sends are no
/// sign either way, so after any it is no longer watched and never ends.
async fn gone(stream: &TcpStream) -> Refused {
    let mut one = [0; 1];
    match stream.peek(&mut one).await {
        Ok(0) => Refused::Left,
        Err(broke) => Refused::Broken(broke),
        Ok(_) => std::future::pending().await,
    }
}

/// Passes the bytes both ways while the host still sends its connections to
/// the machine they go to.
async fn held<A, B>(
    outside: &mut A,
    machine: &mut B,
    standing: &Standing,
    holds: Holds,
    host: &Host,
) -> Result<(), Refused>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    tokio::select! {
        biased;
        lost = standing.lost(holds) => {
            tracing::info!(host = %host.id, reason = %lost, "ending the connection");
            Ok(())
        }
        copied = copy(outside, machine) => copied,
    }
}

async fn copy<A, B>(outside: &mut A, machine: &mut B) -> Result<(), Refused>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    tokio::io::copy_bidirectional_with_sizes(outside, machine, super::BUFFER, super::BUFFER)
        .await
        .map(drop)
        .map_err(Refused::Broken)
}

/// The TLS a host is answered with: the pair of its certificate that covers
/// it. A certificate whose pairs (its own and those before) cover the host
/// no longer gives it none, and says so, naming the host.
fn server_config(
    view: &View,
    id: &CertificateId,
    host: &str,
    inside: Inside,
) -> Result<Arc<ServerConfig>, Refused> {
    let certificate = match view.certificate_for(id, host) {
        Some(certificate) => certificate,
        None => {
            if view.certificate(id).is_some() {
                tracing::warn!(
                    certificate = %id,
                    host,
                    "no pair of the certificate covers the host: it has none until one does"
                );
            }
            return Err(Refused::NoCertificate(id.clone()));
        }
    };
    built(view, id, certificate, inside).map_err(|why| Refused::Unusable {
        id: id.clone(),
        why,
    })
}

/// A certificate pair as it was read, and what was built of it.
struct Built {
    chain: String,
    key: String,
    config: Arc<ServerConfig>,
}

/// What was built of each certificate's pair, for each way it is shown: read
/// once each time the pair changes, not at each connection.
static BUILT: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<(CertificateId, Inside), Built>>,
> = std::sync::LazyLock::new(Default::default);

fn built(
    view: &View,
    id: &CertificateId,
    certificate: &Certificate,
    inside: Inside,
) -> Result<Arc<ServerConfig>, Unusable> {
    let key = (id.clone(), inside);
    let mut kept = BUILT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(built) = kept.get(&key)
        && built.chain == certificate.chain
        && built.key == certificate.key
    {
        return Ok(Arc::clone(&built.config));
    }
    let config = build(certificate, inside)?;
    // What a certificate no longer in the view had built goes.
    kept.retain(|(kept, _), _| view.certificate(kept).is_some());
    kept.insert(
        key,
        Built {
            chain: certificate.chain.clone(),
            key: certificate.key.clone(),
            config: Arc::clone(&config),
        },
    );
    Ok(config)
}

fn build(certificate: &Certificate, inside: Inside) -> Result<Arc<ServerConfig>, Unusable> {
    let chain = CertificateDer::pem_slice_iter(certificate.chain.as_bytes())
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_slice(certificate.key.as_bytes())?;
    let mut config =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(chain, key)?;
    config.alpn_protocols = match inside {
        Inside::Http => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        Inside::Grpc => vec![b"h2".to_vec()],
        Inside::Bytes => Vec::new(),
    };
    Ok(Arc::new(config))
}
