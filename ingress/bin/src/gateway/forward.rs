use std::net::SocketAddr;

use russh::server::{ChannelOpenHandle, Handle, Msg};
use russh::{Channel, ChannelOpenFailure};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::inside::{Arrived, Connection, Init, Place};

/// Carries a forwarded connection both ways until either side ends it, or
/// until `ends`: what was forwarded into the machine ends with what it was
/// forwarded for, whatever its other side still holds open.
pub async fn bridge(channel: Channel<Msg>, mut inside: Connection, ends: &CancellationToken) {
    let mut outside = channel.into_stream();
    tokio::select! {
        copied = tokio::io::copy_bidirectional(&mut outside, &mut inside) => {
            if let Err(error) = copied {
                tracing::debug!(%error, "a forwarded connection broke");
            }
        }
        () = ends.cancelled() => {}
    }
}

/// A connection forwarded into the machine, made there as `user`.
pub async fn tunnel(
    init: Init,
    to: Place,
    user: String,
    channel: Channel<Msg>,
    reply: ChannelOpenHandle,
    ends: CancellationToken,
) {
    match init.tunnel(to, Some(user)).await {
        Ok(inside) => {
            reply.accept().await;
            bridge(channel, inside, &ends).await;
        }
        Err(error) => {
            tracing::debug!(%error, "no tunnel");
            reply.reject(ChannelOpenFailure::ConnectFailed).await;
        }
    }
}

fn originator(arrived: &Arrived) -> (String, u32) {
    arrived
        .from
        .as_deref()
        .and_then(|from| from.parse::<SocketAddr>().ok())
        .map_or_else(
            || ("127.0.0.1".to_owned(), 0),
            |from| (from.ip().to_string(), u32::from(from.port())),
        )
}

/// Where the client asked to be forwarded from inside the machine.
#[derive(Debug, Clone)]
pub enum Back {
    Port { address: String, port: u32 },
    Socket(String),
}

pub async fn back(
    init: Init,
    mut arrivals: mpsc::Receiver<Arrived>,
    from: Back,
    handle: Handle,
    forwarding: CancellationToken,
    ends: CancellationToken,
) {
    loop {
        let arrived = tokio::select! {
            () = forwarding.cancelled() => return,
            arrived = arrivals.recv() => arrived,
        };
        let Some(arrived) = arrived else {
            return;
        };
        let (origin, origin_port) = originator(&arrived);
        let init = init.clone();
        let handle = handle.clone();
        let from = from.clone();
        let ends = ends.clone();
        tokio::spawn(async move {
            let inside = match init.accept(arrived.connection).await {
                Ok(inside) => inside,
                Err(error) => {
                    tracing::debug!(%error, "a forwarded connection was lost");
                    return;
                }
            };
            let opened = match from {
                Back::Port { address, port } => {
                    handle
                        .channel_open_forwarded_tcpip(address, port, origin, origin_port)
                        .await
                }
                Back::Socket(path) => handle.channel_open_forwarded_streamlocal(path).await,
            };
            match opened {
                Ok(channel) => bridge(channel, inside, &ends).await,
                Err(error) => tracing::debug!(%error, "the client took no forwarded connection"),
            }
        });
    }
}

pub async fn agent(
    init: Init,
    mut arrivals: mpsc::Receiver<Arrived>,
    handle: Handle,
    ends: CancellationToken,
) {
    loop {
        let arrived = tokio::select! {
            () = ends.cancelled() => return,
            arrived = arrivals.recv() => arrived,
        };
        let Some(arrived) = arrived else {
            return;
        };
        let init = init.clone();
        let handle = handle.clone();
        let ends = ends.clone();
        tokio::spawn(async move {
            let inside = match init.accept(arrived.connection).await {
                Ok(inside) => inside,
                Err(error) => {
                    tracing::debug!(%error, "an agent connection was lost");
                    return;
                }
            };
            match handle.channel_open_agent().await {
                Ok(channel) => bridge(channel, inside, &ends).await,
                Err(error) => tracing::debug!(%error, "the client took no agent connection"),
            }
        });
    }
}
