//! A connection that may begin with a PROXY protocol v2 header, as an
//! ingress node's copy of a caller's connection does: the caller it names is
//! believed only with what a node of the cluster says of it in the header's
//! own field ([`VOUCHED`]), and a header without it ends the connection.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tonic::transport::server::{Connected, Router, TcpConnectInfo};

/// The header's opening, which no HTTP/2 connection's preface begins with.
pub const SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";

/// The header's field (a TLV of the range PROXY v2 leaves to its users) that
/// carries what a node of the cluster says of the caller.
pub const VOUCHED: u8 = 0xE0;

/// How long a connection has to give its header in full.
const HEADER_WITHIN: Duration = Duration::from_secs(5);

/// How long a header's body may say it is: a node's own is under 100 bytes,
/// and nothing longer is waited for or kept.
const HEADER_LONGEST: usize = 512;

/// What a header names, and the connection it came on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Named {
    /// The caller, as the header names it.
    pub caller: SocketAddr,
    /// The address the caller called, as the header names it.
    pub called: SocketAddr,
    /// The connection's peer: the node that carried it.
    pub from: SocketAddr,
    /// The connection's own end here.
    pub to: SocketAddr,
}

/// Whether the caller a header names is believed, by what it names and
/// what a node said (`said`) of it, if anything. One not believed, for
/// whatever reason, closes nothing: the header is dropped and the
/// connection is the peer's own.
pub type Believe = Arc<dyn Fn(&Named, Option<&[u8]>) -> bool + Send + Sync>;

/// When each peer was last said not to be believed, in seconds since the
/// epoch: a peer is said once a minute at most.
static SAID_FOR: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<IpAddr, u64>>> =
    std::sync::LazyLock::new(Default::default);

/// How many peers are kept before every one is let go.
const SAID_FOR_MOST: usize = 4096;

/// Whether what is said of `peer` now is said: once a minute a peer at most.
pub fn once_a_minute_for(peer: IpAddr) -> bool {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let mut said = SAID_FOR
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if said.len() >= SAID_FOR_MOST {
        said.retain(|_, at| now.saturating_sub(*at) < 60);
        if said.len() >= SAID_FOR_MOST {
            said.clear();
        }
    }
    match said.get(&peer) {
        Some(at) if now.saturating_sub(*at) < 60 => false,
        _ => {
            said.insert(peer, now);
            true
        }
    }
}

/// How many headers were not believed from peers that are no nodes since
/// it was last said, and when it was.
static NOT_BELIEVED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static NOT_BELIEVED_SAID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Counts a header not believed from a peer that is no node of the
/// cluster, and says how many at info once a minute at most, with the last
/// reason: anyone who reaches the port can send one, from as many addresses
/// as they hold, so none is said by its address.
pub fn not_believed_counted(why: &str) {
    use std::sync::atomic::Ordering;
    NOT_BELIEVED.fetch_add(1, Ordering::Relaxed);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let before = NOT_BELIEVED_SAID.load(Ordering::Relaxed);
    if now.saturating_sub(before) >= 60
        && NOT_BELIEVED_SAID
            .compare_exchange(before, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        let not_believed = NOT_BELIEVED.swap(0, Ordering::Relaxed);
        tracing::info!(
            not_believed,
            last = why,
            "callers named by peers that are no nodes were not believed since this was last said: each was counted under its peer"
        );
    }
}

/// What a header read whole says: the caller and the address it called,
/// and what its [`VOUCHED`] field says; or why it names nobody.
enum Header {
    Named(SocketAddr, SocketAddr, Option<Vec<u8>>),
    Unread(&'static str),
}

/// A connection taken, with the caller it is from: the peer's own, or the
/// one a header names that is believed.
pub struct Carried {
    stream: TcpStream,
    caller: SocketAddr,
    local: Option<SocketAddr>,
}

impl Connected for Carried {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> TcpConnectInfo {
        TcpConnectInfo {
            local_addr: self.local,
            remote_addr: Some(self.caller),
        }
    }
}

impl AsyncRead for Carried {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Carried {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

fn refused(why: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

/// `stream` as it is taken: a connection without a header is from its peer;
/// one with a header is from the caller it names when `believe` takes what
/// it says of it, and from its peer otherwise, the header dropped. Only a
/// header that is no PROXY v2 header, is longer than a node's, or does not
/// end in time ends the connection, as any caller that sends no request.
pub async fn carried(stream: TcpStream, believe: &Believe) -> io::Result<Carried> {
    let peer = stream.peer_addr()?;
    let local = stream.local_addr()?;
    let mut first = [0; 1];
    let peeked = tokio::time::timeout(HEADER_WITHIN, stream.peek(&mut first))
        .await
        .map_err(|_| refused("nothing arrived in time"))??;
    if peeked == 0 || first[0] != SIGNATURE[0] {
        return Ok(Carried {
            stream,
            caller: peer,
            local: Some(local),
        });
    }
    let mut stream = stream;
    let header = tokio::time::timeout(HEADER_WITHIN, header(&mut stream))
        .await
        .map_err(|_| refused("the header did not arrive in time"))??;
    let caller = match header {
        Header::Named(caller, called, said) => {
            let named = Named {
                caller,
                called,
                from: peer,
                to: local,
            };
            match believe(&named, said.as_deref()) {
                true => caller,
                false => peer,
            }
        }
        Header::Unread(why) => {
            not_believed_counted(why);
            peer
        }
    };
    Ok(Carried {
        stream,
        caller,
        local: Some(local),
    })
}

/// Reads a PROXY v2 header whole: the caller it names and the address it
/// called, and what its [`VOUCHED`] field says, if it has one.
async fn header(stream: &mut TcpStream) -> io::Result<Header> {
    let mut fixed = [0; 16];
    stream.read_exact(&mut fixed).await?;
    let (signature, rest) = fixed.split_at(12);
    if signature != SIGNATURE || rest[0] != 0x21 {
        return Err(refused("not a PROXY v2 header that proxies"));
    }
    let length = usize::from(u16::from_be_bytes([rest[2], rest[3]]));
    if length > HEADER_LONGEST {
        return Err(refused("a header longer than a node's"));
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    let (caller, called, mut fields) = match rest[1] {
        0x11 if body.len() >= 12 => {
            let caller = Ipv4Addr::new(body[0], body[1], body[2], body[3]);
            let called = Ipv4Addr::new(body[4], body[5], body[6], body[7]);
            let (from, to) = (
                u16::from_be_bytes([body[8], body[9]]),
                u16::from_be_bytes([body[10], body[11]]),
            );
            (
                SocketAddr::new(IpAddr::V4(caller), from),
                SocketAddr::new(IpAddr::V4(called), to),
                &body[12..],
            )
        }
        0x21 if body.len() >= 36 => {
            let address = |at: &[u8]| {
                let mut octets = [0; 16];
                octets.copy_from_slice(at);
                Ipv6Addr::from(octets).to_canonical()
            };
            let (from, to) = (
                u16::from_be_bytes([body[32], body[33]]),
                u16::from_be_bytes([body[34], body[35]]),
            );
            (
                SocketAddr::new(address(&body[..16]), from),
                SocketAddr::new(address(&body[16..32]), to),
                &body[36..],
            )
        }
        _ => return Ok(Header::Unread("a header that names no TCP caller")),
    };
    while let [kind, high, low, after @ ..] = fields {
        let length = usize::from(u16::from_be_bytes([*high, *low]));
        let Some((value, next)) = after.split_at_checked(length) else {
            return Ok(Header::Unread("a header field longer than the header"));
        };
        if *kind == VOUCHED {
            return Ok(Header::Named(caller, called, Some(value.to_vec())));
        }
        fields = next;
    }
    Ok(Header::Named(caller, called, None))
}

/// How many connections were refused since it was last said, and when.
static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static REFUSED_SAID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Says a refused connection at debug, and how many were refused at info
/// at most once a minute: anyone who reaches the port can make one.
fn refused_said(error: &io::Error) {
    use std::sync::atomic::Ordering;
    tracing::debug!(%error, "a connection is refused");
    REFUSED.fetch_add(1, Ordering::Relaxed);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let before = REFUSED_SAID.load(Ordering::Relaxed);
    if now.saturating_sub(before) >= 60
        && REFUSED_SAID
            .compare_exchange(before, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        let refused = REFUSED.swap(0, Ordering::Relaxed);
        tracing::info!(refused, last = %error, "connections were refused since this was last said");
    }
}

/// Serves `router` at `at` as [`crate::serve_tcp_within`] does, each
/// connection taken as [`carried`] takes it: one refused is closed, and the
/// others go on being taken.
pub async fn serve_carried_within(
    router: Router,
    at: SocketAddr,
    believe: Believe,
    stop: CancellationToken,
    grace: Duration,
) -> Result<(), crate::Error> {
    let listener = TcpListener::bind(at)
        .await
        .map_err(|source| crate::Error::Listen {
            at: at.to_string(),
            source,
        })?;
    tracing::info!(%at, "listening");
    let (taken, incoming) = tokio::sync::mpsc::channel::<io::Result<Carried>>(64);
    let accepting = {
        let stop = stop.clone();
        async move {
            loop {
                let accepted = tokio::select! {
                    () = stop.cancelled() => return,
                    accepted = listener.accept() => accepted,
                };
                let stream = match accepted {
                    Ok((stream, _)) => stream,
                    Err(error) => {
                        tracing::debug!(%error, "a connection could not be taken");
                        continue;
                    }
                };
                if let Err(error) = stream.set_nodelay(true) {
                    tracing::debug!(%error, "a connection's delay could not be turned off");
                    continue;
                }
                let (taken, believe) = (taken.clone(), believe.clone());
                tokio::spawn(async move {
                    match carried(stream, &believe).await {
                        Ok(carried) => {
                            let _ = taken.send(Ok(carried)).await;
                        }
                        Err(error) => refused_said(&error),
                    }
                });
            }
        }
    };
    let served = router.serve_with_incoming_shutdown(
        tokio_stream::wrappers::ReceiverStream::new(incoming),
        stop.clone().cancelled_owned(),
    );
    let accepting = tokio::spawn(accepting);
    let served = crate::within_grace(served, &stop, grace).await;
    accepting.abort();
    served.map_err(|source| crate::Error::Serve {
        at: at.to_string(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt as _;

    fn header_of(caller: SocketAddr, fields: &[(u8, &[u8])]) -> Vec<u8> {
        let mut body = Vec::new();
        let family = match caller.ip() {
            IpAddr::V4(ip) => {
                body.extend_from_slice(&ip.octets());
                body.extend_from_slice(&[127, 0, 0, 1]);
                0x11
            }
            IpAddr::V6(ip) => {
                body.extend_from_slice(&ip.octets());
                body.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
                0x21
            }
        };
        body.extend_from_slice(&caller.port().to_be_bytes());
        body.extend_from_slice(&443u16.to_be_bytes());
        for (kind, value) in fields {
            body.push(*kind);
            body.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
            body.extend_from_slice(value);
        }
        let mut header = SIGNATURE.to_vec();
        header.extend_from_slice(&[0x21, family]);
        header.extend_from_slice(&u16::try_from(body.len()).unwrap().to_be_bytes());
        header.extend_from_slice(&body);
        header
    }

    async fn taken(sent: Vec<u8>) -> io::Result<(SocketAddr, SocketAddr, Vec<u8>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        let sending = tokio::spawn(async move {
            let mut stream = TcpStream::connect(at).await.unwrap();
            let peer = stream.local_addr().unwrap();
            stream.write_all(&sent).await.unwrap();
            stream.write_all(b"PRI * HTTP/2.0").await.unwrap();
            stream.shutdown().await.unwrap();
            peer
        });
        let (stream, _) = listener.accept().await.unwrap();
        let believe: Believe = Arc::new(|named: &Named, said: Option<&[u8]>| {
            named.called.port() == 443
                && named.from.ip() == named.to.ip()
                && said == Some(named.caller.to_string().as_bytes())
        });
        let peer = sending.await.unwrap();
        let mut carried = carried(stream, &believe).await?;
        let mut after = Vec::new();
        carried.read_to_end(&mut after).await.unwrap();
        Ok((carried.caller, peer, after))
    }

    #[tokio::test]
    async fn a_connection_without_a_header_is_from_its_peer() {
        let (caller, peer, after) = taken(Vec::new()).await.unwrap();
        assert_eq!(caller, peer);
        assert_eq!(after, b"PRI * HTTP/2.0");
    }

    #[tokio::test]
    async fn a_header_vouched_for_names_the_caller_and_is_read_no_further() {
        for caller in ["203.0.113.9:50000", "[2001:db8::1]:1"] {
            let caller: SocketAddr = caller.parse().unwrap();
            let said = caller.to_string();
            let header = header_of(caller, &[(0x04, b"no"), (VOUCHED, said.as_bytes())]);
            let (taken, _, after) = taken(header).await.unwrap();
            assert_eq!(taken, caller);
            assert_eq!(after, b"PRI * HTTP/2.0");
        }
    }

    /// A header not believed, for whatever reason, closes nothing: it is
    /// read and dropped and the connection is its peer's. Only one that is no
    /// PROXY v2 header, or is longer than a node's, ends it.
    #[tokio::test]
    async fn a_header_not_believed_is_dropped_and_the_connection_is_the_peer_s() {
        let caller: SocketAddr = "203.0.113.9:50000".parse().unwrap();
        let mut no_caller = header_of(caller, &[]);
        no_caller[13] = 0x00;
        let mut field_too_long = header_of(caller, &[(VOUCHED, b"203.0.113.9:50000")]);
        let at = field_too_long.len() - 19;
        field_too_long[at] = 0xff;
        for header in [
            header_of(caller, &[]),
            header_of(caller, &[(VOUCHED, b"203.0.113.10:50000")]),
            header_of(caller, &[(VOUCHED, b"203.0.113.9:50001")]),
            no_caller,
            field_too_long,
        ] {
            let (taken, peer, after) = taken(header.clone()).await.unwrap();
            assert_eq!(taken, peer, "{header:?}");
            assert_eq!(after, b"PRI * HTTP/2.0");
        }
        for header in [
            header_of(caller, &[(VOUCHED, b"203.0.113.9:50000")])[..20].to_vec(),
            header_of(
                caller,
                &[(0x04, &[0; 600]), (VOUCHED, b"203.0.113.9:50000")],
            ),
        ] {
            assert!(taken(header).await.is_err());
        }
    }
}
